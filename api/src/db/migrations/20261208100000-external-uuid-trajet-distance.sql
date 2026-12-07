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

-- Cycle de vie : brouillon, validée, publiée, refusée (motif obligatoire, effacé quand l'auteur resoumet).
ALTER TABLE policy.external DROP CONSTRAINT external_status_check;
ALTER TABLE policy.external ADD CONSTRAINT external_status_check
  CHECK (status IN ('draft', 'validated', 'published', 'rejected'));
ALTER TABLE policy.external
  ADD COLUMN rejection_reason text,
  ADD COLUMN rejected_at timestamptz,
  ADD COLUMN rejected_by int REFERENCES auth.users(_id) ON DELETE SET NULL,
  ADD COLUMN published_at timestamptz,
  ADD COLUMN published_by int REFERENCES auth.users(_id) ON DELETE SET NULL;
ALTER TABLE policy.external ADD CONSTRAINT external_rejection_reason_check
  CHECK ((status = 'rejected') = (rejection_reason IS NOT NULL));

-- Traçabilité : l'utilisateur et le périmètre (opérateur ou territoire) de chaque création, modification et suppression.
-- Une clé d'API n'a pas d'utilisateur : seul l'opérateur est renseigné.
ALTER TABLE policy.external
  ADD COLUMN created_by_user_id int REFERENCES auth.users(_id) ON DELETE SET NULL,
  ADD COLUMN updated_by_user_id int REFERENCES auth.users(_id) ON DELETE SET NULL,
  ADD COLUMN updated_by_operator_id int REFERENCES operator.operators(_id),
  ADD COLUMN updated_by_territory_id int REFERENCES territory.territory_group(_id),
  ADD COLUMN deleted_by_user_id int REFERENCES auth.users(_id) ON DELETE SET NULL,
  ADD COLUMN deleted_by_operator_id int REFERENCES operator.operators(_id),
  ADD COLUMN deleted_by_territory_id int REFERENCES territory.territory_group(_id),
  ADD CONSTRAINT external_updated_by_scope_check CHECK (updated_by_operator_id IS NULL OR updated_by_territory_id IS NULL),
  ADD CONSTRAINT external_deleted_by_scope_check CHECK (deleted_by_operator_id IS NULL OR deleted_by_territory_id IS NULL);

-- Unicité par auteur (opérateur, territoire ou équipe RPC) et, à la validation, un seul exemplaire validé ou publié par
-- territoire et date. Un même SIREN en epci et en aom compte pour un seul territoire.
DROP INDEX policy.external_territory_start_key;
CREATE UNIQUE INDEX external_author_territory_start_key
  ON policy.external (
    COALESCE(created_by_operator_id, 0), COALESCE(created_by_territory_id, 0),
    (CASE WHEN territory_type IN ('epci', 'aom') THEN 'siren' ELSE territory_type END), territory_code, date_debut
  )
  WHERE deleted_at IS NULL;
CREATE UNIQUE INDEX external_validated_territory_start_key
  ON policy.external (
    (CASE WHEN territory_type IN ('epci', 'aom') THEN 'siren' ELSE territory_type END), territory_code, date_debut
  )
  WHERE status IN ('validated', 'published') AND deleted_at IS NULL;
