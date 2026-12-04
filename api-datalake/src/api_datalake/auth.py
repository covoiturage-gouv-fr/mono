"""Authentification des routes /partners par JWT RS256 à deux émetteurs (ADR 0015 de l'infra).

- Dex : jetons des applications opérateur (password grant), `aud` = client id `pdc`.
- API : jetons courts émis par `GET /auth/token` pour les utilisateurs en session,
  `aud` = `api-datalake`, avec le `territory_id` du contexte actif.

Les deux portent `name = "<role>:<operator_id>"`. Le périmètre de l'appelant en découle :
un opérateur ne voit que ses lignes, un territoire que ses campagnes, le registre tout.
"""

import logging
from dataclasses import dataclass
from typing import Literal, Protocol

import jwt
from fastapi import Request
from starlette.concurrency import run_in_threadpool

from .config import Settings

logger = logging.getLogger("api_datalake")

IssuerKind = Literal["dex", "api"]


class AuthError(Exception):
    def __init__(self, status: int, reason: str):
        super().__init__(reason)
        self.status = status
        self.reason = reason


@dataclass(frozen=True)
class Caller:
    sub: str | None
    role: str
    operator_id: int | None
    territory_id: int | None


class _SigningKeySource(Protocol):
    def get_signing_key_from_jwt(self, token: str): ...


@dataclass(frozen=True)
class Issuer:
    kind: IssuerKind
    issuer: str
    audience: str
    jwks: _SigningKeySource


def _parse_name(name) -> tuple[str, int]:
    parts = name.split(":") if isinstance(name, str) else []
    if len(parts) != 2 or not parts[0] or not parts[1].isdigit():
        raise AuthError(401, "malformed_subject")
    return parts[0], int(parts[1])


def caller_from_claims(kind: IssuerKind, claims: dict) -> Caller:
    role, operator_id = _parse_name(claims.get("name"))
    sub = claims.get("sub")

    if role.startswith("operator.") and operator_id > 0:
        return Caller(sub=sub, role=role, operator_id=operator_id, territory_id=None)

    # Dex n'émet que des jetons d'application opérateur : tout autre rôle reste hors de ces routes.
    if kind == "api":
        if role.startswith("registry."):
            return Caller(sub=sub, role=role, operator_id=None, territory_id=None)
        territory_id = claims.get("territory_id")
        # bool est un int en Python : True passerait pour le territoire 1.
        if role.startswith("territory.") and type(territory_id) is int and territory_id > 0:
            return Caller(sub=sub, role=role, operator_id=None, territory_id=territory_id)

    raise AuthError(403, "no_scope")


class TokenVerifier:
    def __init__(self, issuers: list[Issuer]):
        self._issuers = {i.issuer: i for i in issuers}

    def verify(self, token: str) -> Caller:
        try:
            unverified = jwt.decode(token, options={"verify_signature": False})
        except jwt.PyJWTError:
            raise AuthError(401, "malformed_token") from None

        # L'émetteur annoncé ne sert qu'à choisir la clé : la signature, `iss` et `aud`
        # sont ensuite vérifiés contre cet émetteur.
        issuer = self._issuers.get(unverified.get("iss"))
        if issuer is None:
            raise AuthError(401, "unknown_issuer")

        try:
            key = issuer.jwks.get_signing_key_from_jwt(token).key
        except jwt.PyJWKClientConnectionError:
            logger.warning("jwks unreachable for %s issuer", issuer.kind)
            raise AuthError(503, "jwks_unreachable") from None
        except jwt.PyJWTError:
            raise AuthError(401, "unknown_key") from None

        try:
            claims = jwt.decode(
                token,
                key,
                algorithms=["RS256"],
                audience=issuer.audience,
                issuer=issuer.issuer,
                options={"require": ["exp", "iss", "aud"]},
            )
        except jwt.PyJWTError as e:
            raise AuthError(401, type(e).__name__) from None

        return caller_from_claims(issuer.kind, claims)


def build_verifier(settings: Settings) -> TokenVerifier:
    """Émetteurs configurés par `AUTH_*` ; un émetteur incomplet est ignoré (refus par défaut)."""
    issuers = []
    for kind, iss, jwks_url, aud in (
        ("dex", settings.auth_dex_issuer, settings.auth_dex_jwks_url, settings.auth_dex_audience),
        ("api", settings.auth_api_issuer, settings.auth_api_jwks_url, settings.auth_api_audience),
    ):
        if iss and jwks_url and aud:
            # PyJWKClient garde le JWKS en cache et ne le relit que sur un `kid` inconnu.
            jwks = jwt.PyJWKClient(jwks_url, cache_jwk_set=True, lifespan=300, timeout=5)
            issuers.append(Issuer(kind=kind, issuer=iss, audience=aud, jwks=jwks))
    return TokenVerifier(issuers)


async def require_caller(request: Request) -> Caller:
    """Dépendance FastAPI : appelant authentifié, ou AuthError (401/403/503)."""
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise AuthError(401, "missing_token")
    try:
        # Un `kid` inconnu déclenche un appel HTTP bloquant au JWKS : hors de la boucle.
        caller = await run_in_threadpool(request.app.state.verifier.verify, token)
    except AuthError as e:
        logger.info("token rejected on %s: %s", request.url.path, e.reason)
        raise
    request.state.sub = caller.sub
    request.state.role = caller.role
    return caller
