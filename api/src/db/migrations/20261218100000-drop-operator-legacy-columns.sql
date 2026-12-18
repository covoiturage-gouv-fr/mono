-- Plus écrites par l'API : vignettes et colonnes JSON des opérateurs. La vue lue par le datalake est recréée sans elles.
DROP VIEW IF EXISTS dlk_export.operator_operators;
DROP TABLE IF EXISTS operator.thumbnails;
ALTER TABLE operator.operators
  DROP COLUMN IF EXISTS company,
  DROP COLUMN IF EXISTS address,
  DROP COLUMN IF EXISTS bank,
  DROP COLUMN IF EXISTS contacts;

CREATE VIEW dlk_export.operator_operators AS
SELECT _id, created_at, updated_at, deleted_at, name, legal_name, siret, cgu_accepted_at, cgu_accepted_by, uuid, support
FROM operator.operators;

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'datalake_fdw') THEN
    GRANT SELECT ON dlk_export.operator_operators TO datalake_fdw;
  END IF;
END
$$;
