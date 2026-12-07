-- Campagnes déclarées, API opérateurs v3.5 :
-- identifiant public (l'_id serial reste interne) et même nom de distance qu'à l'API (km).
ALTER TABLE policy.external ADD COLUMN uuid uuid NOT NULL DEFAULT gen_random_uuid();
ALTER TABLE policy.external ADD CONSTRAINT external_uuid_key UNIQUE (uuid);

ALTER TABLE policy.external RENAME COLUMN trajet_longueur_min TO trajet_distance_min;
ALTER TABLE policy.external RENAME COLUMN trajet_longueur_max TO trajet_distance_max;
ALTER TABLE policy.external RENAME CONSTRAINT external_trajet_longueur_min_check TO external_trajet_distance_min_check;
ALTER TABLE policy.external RENAME CONSTRAINT external_trajet_longueur_max_check TO external_trajet_distance_max_check;
