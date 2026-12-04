-- =============================================================================
-- 0009_app_partners — schéma cible espace partenaire + droits datalake_partners_ro
-- =============================================================================
--
-- Les graphs de l'espace partenaire (api-datalake) ne lisent que des modèles dbt
-- matérialisés dans le schéma `app_partners`, via le rôle en lecture seule
-- `datalake_partners_ro` (créé par l'infra).
--
-- Jouée par le rôle `datalake` (propriétaire des schémas dbt) :
--   1. crée le schéma app_partners (owner datalake) ;
--   2. ouvre USAGE + un DEFAULT PRIVILEGE SELECT à datalake_partners_ro, posé AVANT
--      que dbt matérialise quoi que ce soit (chaque table créée ensuite hérite du SELECT).
--
-- Idempotent. Les grants sont gardés par un test d'existence du rôle (comme 0004) :
-- sans le rôle, le schéma est créé et la migration n'échoue pas.
-- -----------------------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS app_partners AUTHORIZATION datalake;

-- Données sous secret des affaires : aucun autre rôle de lecture ne voit app_partners.
REVOKE ALL ON SCHEMA app_partners FROM PUBLIC;

DO $$
DECLARE
  r text;
  s text;
BEGIN
  FOREACH r IN ARRAY ARRAY['datalake_api_ro', 'datalake_mb_ro'] LOOP
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
      EXECUTE format('REVOKE ALL ON SCHEMA app_partners FROM %I', r);
      EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA app_partners FROM %I', r);
    END IF;
  END LOOP;

  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'datalake_partners_ro') THEN
    RAISE NOTICE 'role datalake_partners_ro absent — schéma créé, droits différés (infra)';
    RETURN;
  END IF;

  GRANT USAGE ON SCHEMA app_partners TO datalake_partners_ro;
  GRANT SELECT ON ALL TABLES IN SCHEMA app_partners TO datalake_partners_ro;
  ALTER DEFAULT PRIVILEGES FOR ROLE datalake IN SCHEMA app_partners
    GRANT SELECT ON TABLES TO datalake_partners_ro;

  -- Le preset readonly Scaleway est trop large : datalake_partners_ro ne voit QUE app_partners.
  -- Seuls les droits accordés par datalake sont révocables ici (cf. 0004).
  FOR s IN
    SELECT nspname FROM pg_namespace
    WHERE nspname NOT IN ('app_partners', 'pg_catalog', 'information_schema')
      AND nspname NOT LIKE 'pg\_%'
  LOOP
    EXECUTE format('REVOKE USAGE ON SCHEMA %I FROM datalake_partners_ro', s);
    EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM datalake_partners_ro', s);
  END LOOP;
END $$;
