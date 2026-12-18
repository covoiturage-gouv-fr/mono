-- Créé en CONCURRENTLY par l'infra avant le déploiement : no-op en prod.
CREATE INDEX IF NOT EXISTS carpools_operator_id_start_datetime_idx ON carpool_v2.carpools (operator_id, start_datetime);
