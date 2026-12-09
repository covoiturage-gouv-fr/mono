"""Configuration par variables d'environnement.

Réutilise les variables `DBT_*` du datalake pour pointer sur la même base
`datalake_production` (lecture des modèles `zone_exposed`).
"""

from psycopg.conninfo import make_conninfo
from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_TRUTHY = {"1", "true", "yes", "on"}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Mode maintenance : piloté par le ConfigMap (variable MAINTENANCE_MODE).
    maintenance_mode: bool = False

    # Base datalake (mêmes variables que dbt/pipelines)
    dbt_host: str = "localhost"
    dbt_port: int = 5432
    dbt_user: str = "postgres"
    dbt_password: str = ""
    dbt_dbname: str = "datalake"
    # Routes internes (espace partenaire) : clés Bearer (NEXT = rotation) et rôle PG dédié.
    # Vides = routes internes en 503 (échec fermé).
    datalake_internal_key: str = ""
    datalake_internal_key_next: str = ""
    partners_db_user: str = ""
    partners_db_password: str = ""
    # Plafond par requête : borne les requêtes trop longues, protège le pool (ms).
    # location lit désormais un agrégat exposé indexé (plus de scan de carpools).
    db_statement_timeout_ms: int = 5000

    # Cache
    redis_url: str | None = None
    redis_ca: str | None = None  # CA privée (PEM) pour Redis TLS ; None en dev clair
    cache_ttl_seconds: int = 24 * 3600
    # Copie de secours (clé sans version), servie si la requête SQL expire.
    cache_stale_ttl_seconds: int = 7 * 24 * 3600
    # TTL dédié aux endpoints à espace de clés large (recherche texte libre) :
    # borne la croissance mémoire Redis sur les termes tapés une seule fois.
    search_cache_ttl_seconds: int = 3600
    # Carte des flux par tronçon : fermée (404) tant que la DPO n'a pas validé seuil et classes.
    edge_flows_enabled: bool = False

    # CORS (origines autorisées, séparées par des virgules)
    cors_origins: str = "*"

    @field_validator("maintenance_mode", mode="before")
    @classmethod
    def _parse_maintenance(cls, v):
        """Parsing tolérant et insensible à la casse ; tout le reste = inactif."""
        if isinstance(v, bool):
            return v
        return str(v).strip().lower() in _TRUTHY

    @property
    def internal_keys(self) -> list[str]:
        return [k for k in (self.datalake_internal_key, self.datalake_internal_key_next) if k]

    @property
    def partners_configured(self) -> bool:
        return bool(self.partners_db_user and self.partners_db_password)

    def conninfo(self, user: str | None = None, password: str | None = None) -> str:
        # `default_transaction_read_only` : garde-fou en profondeur — même si le rôle
        # PG a des droits d'écriture, aucune requête de l'API ne peut muter la base.
        # `statement_timeout` : coupe les requêtes trop longues avant qu'elles ne
        # saturent le pool. `jit=off` : le JIT coûte 15-30 % sur ces requêtes courtes.
        # `make_conninfo` échappe correctement chaque valeur
        # (mot de passe avec espace/quote inclus).
        options = (
            f"-c statement_timeout={self.db_statement_timeout_ms} "
            "-c default_transaction_read_only=on "
            "-c jit=off"
        )
        return make_conninfo(
            host=self.dbt_host,
            port=self.dbt_port,
            user=self.dbt_user if user is None else user,
            password=self.dbt_password if password is None else password,
            dbname=self.dbt_dbname,
            options=options,
        )


settings = Settings()
