-- Identité ProConnect liée au compte : enregistrée au premier login, remise à NULL par user:unlink-proconnect.
ALTER TABLE auth.users ADD COLUMN IF NOT EXISTS proconnect_sub varchar;
ALTER TABLE auth.users ADD COLUMN IF NOT EXISTS proconnect_issuer varchar;

CREATE UNIQUE INDEX IF NOT EXISTS users_proconnect_sub_key ON auth.users (proconnect_sub)
WHERE proconnect_sub IS NOT NULL;
