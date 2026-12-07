-- Campagnes déclarées, API opérateurs v3.5 :
-- identifiant public (l'_id serial reste interne) et même nom de distance qu'à l'API (km).
ALTER TABLE policy.external ADD COLUMN uuid uuid NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE policy.external ADD CONSTRAINT external_uuid_key UNIQUE (uuid);

ALTER TABLE policy.external RENAME COLUMN trajet_longueur_min TO trajet_distance_min;
ALTER TABLE policy.external RENAME COLUMN trajet_longueur_max TO trajet_distance_max;
ALTER TABLE policy.external RENAME CONSTRAINT external_trajet_longueur_min_check TO external_trajet_distance_min_check;
ALTER TABLE policy.external RENAME CONSTRAINT external_trajet_longueur_max_check TO external_trajet_distance_max_check;

-- Budget jusqu'à 50 M€ (5e9 centimes) : au-delà d'un int.
ALTER TABLE policy.external ALTER COLUMN budget_incitations TYPE bigint;

-- Unicité par auteur (opérateur, territoire ou équipe RPC) et, à la validation, un seul exemplaire validé par territoire et date.
DROP INDEX policy.external_territory_start_key;
CREATE UNIQUE INDEX external_author_territory_start_key
  ON policy.external (
    COALESCE(created_by_operator_id, 0), COALESCE(created_by_territory_id, 0), territory_type, territory_code, date_debut
  )
  WHERE deleted_at IS NULL;
CREATE UNIQUE INDEX external_validated_territory_start_key
  ON policy.external (territory_type, territory_code, date_debut)
  WHERE status = 'validated' AND deleted_at IS NULL;
