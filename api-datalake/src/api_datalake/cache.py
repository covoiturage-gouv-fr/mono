"""Cache applicatif Redis pour l'observatoire.

Stratégie (reprise du cache historique fait main) : on stocke le **payload déjà
gzippé** et on le sert tel quel en `Content-Encoding: gzip` — zéro recompression
par requête, gros gain sur les flux volumineux.

Invalidation par **version de publication** : la clé de cache embarque une version
(dérivée du cutoff de publication `period.published_until` + un compteur `obs:cache:version`
que le pipeline dbt incrémente à chaque publication). Changer de version rend les
anciennes entrées inatteignables ; elles expirent ensuite par TTL.

Une copie de secours (clé sans version, TTL long) est écrite à chaque MISS : elle
est servie (`X-Cache: STALE`) si la requête SQL dépasse le `statement_timeout`.
"""

import gzip
import hashlib
import json
import logging

from .config import settings

logger = logging.getLogger("api_datalake")

_VERSION_KEY = "obs:cache:version"
_client = None


def open_redis():
    """Ouvre le client Redis si `REDIS_URL` est configuré, sinon None (cache off).

    Pour un URL `rediss://`, on vérifie le certificat TLS contre la CA privée
    fournie par `REDIS_CA` (PEM en mémoire, aucun montage de fichier). La
    vérification n'est **jamais** désactivée. Les paramètres TLS ne sont passés
    que pour `rediss://` (sinon `from_url` refuse des « SSL arguments » sur une
    connexion non chiffrée).
    """
    global _client
    if _client is None and settings.redis_url:
        import redis.asyncio as aioredis
        kwargs = {}
        if settings.redis_url.startswith("rediss://") and settings.redis_ca:
            kwargs["ssl_ca_data"] = settings.redis_ca
        _client = aioredis.from_url(settings.redis_url, **kwargs)
    return _client


async def close_redis() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


def get_redis():
    """FastAPI dependency : le client Redis courant (ou None). Surchargeable en test."""
    return _client


def _digest(route: str, params: dict) -> str:
    canonical = json.dumps(params, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(f"{route}?{canonical}".encode()).hexdigest()[:32]


def build_cache_key(version: str, route: str, params: dict) -> str:
    """Clé stable, indépendante de l'ordre des params, préfixée par la version."""
    return f"obs:{version}:{_digest(route, params)}"


def build_partners_key(version: str, route: str, params: dict) -> str:
    """Clé du cache privé partenaires : préfixe distinct, aucune copie STALE."""
    return f"partners:{version}:{_digest(route, params)}"


def build_stale_key(cutoff: str | None, route: str, params: dict) -> str:
    """Clé de la copie de secours : survit au bump, pas à un changement de cutoff."""
    return f"obs:stale:{cutoff or 'none'}:{_digest(route, params)}"


def gzip_payload(data) -> bytes:
    """Sérialise en JSON compact puis gzip (niveau 3).

    La compression n'a lieu que sur cache MISS ; sur un event-loop unique borné à
    0,5 CPU, le niveau 6 alourdissait la boucle sur les gros payloads. Niveau 3 :
    nettement moins de CPU, ratio quasi équivalent (compromis, cf. plan §Notes).
    """
    raw = json.dumps(data, separators=(",", ":"), default=str).encode()
    return gzip.compress(raw, compresslevel=3)


async def publication_version(redis, cutoff: str | None) -> str:
    """Version courante = cutoff + compteur de publication.

    Le compteur permet une invalidation explicite (bump côté pipeline) même si le
    cutoff ne bouge pas. Absent ou Redis en panne -> `0` (jamais d'exception).
    """
    counter = None
    if redis is not None:
        try:
            counter = await redis.get(_VERSION_KEY)
        except Exception:
            logger.warning("cache version read failed", exc_info=True)
    counter = counter.decode() if isinstance(counter, bytes) else (counter or "0")
    return f"{cutoff or 'none'}.{counter}"


async def cache_get(redis, key):
    """Renvoie `(valeur|None, ok)`. `ok=False` si Redis est en panne.

    Une panne (TLS, réseau, indispo) ne lève jamais : on sert alors depuis PG.
    Cache désactivé (redis/clé absents) n'est pas une panne -> `ok=True`.
    """
    if redis is None or key is None:
        return None, True
    try:
        return await redis.get(key), True
    except Exception:
        logger.warning("cache read failed, serving uncached", exc_info=True)
        return None, False


async def cache_set(redis, key, blob, ttl) -> None:
    """Écrit dans le cache sans jamais lever (best-effort)."""
    if redis is None or key is None:
        return
    try:
        await redis.set(key, blob, ex=ttl)
    except Exception:
        logger.warning("cache write failed", exc_info=True)
