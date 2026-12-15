-- Métadonnées des clés d'API opérateur (les secrets restent dans Dex). Pas de reprise possible pour l'existant.
CREATE TABLE IF NOT EXISTS auth.credentials (
  token_id varchar PRIMARY KEY,
  operator_id integer NOT NULL,
  label varchar(100),
  created_by integer REFERENCES auth.users(_id) ON DELETE SET NULL,
  created_at timestamptz,
  last_used_at timestamptz
);

CREATE INDEX IF NOT EXISTS credentials_operator_id_idx ON auth.credentials (operator_id);
