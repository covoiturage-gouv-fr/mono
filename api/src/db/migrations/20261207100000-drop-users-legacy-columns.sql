-- Colonnes mortes depuis ProConnect : plus de mot de passe, téléphone, jeton ni statut applicatif.
ALTER TABLE auth.users
  DROP COLUMN IF EXISTS phone,
  DROP COLUMN IF EXISTS password,
  DROP COLUMN IF EXISTS token,
  DROP COLUMN IF EXISTS token_expires_at,
  DROP COLUMN IF EXISTS ui_status,
  DROP COLUMN IF EXISTS status;

DROP TYPE IF EXISTS auth.user_status_enum;
