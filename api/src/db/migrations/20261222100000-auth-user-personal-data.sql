-- Données personnelles des comptes dans une table jointe, chiffrées par l'application (trousseau versionné).
-- key_version 1 = clé vide = valeurs en clair. Les colonnes d'origine de auth.users restent, vidées par `user:reencrypt`.
DO $$
DECLARE
  colliding text;
BEGIN
  -- users_email_idx est sensible à la casse : lower(trim()) peut fusionner deux comptes.
  SELECT string_agg(_id::text, ', ' ORDER BY _id) INTO colliding
  FROM auth.users
  WHERE lower(trim(email)) IN (
    SELECT lower(trim(email)) FROM auth.users GROUP BY 1 HAVING count(*) > 1
  );
  IF colliding IS NOT NULL THEN
    RAISE EXCEPTION 'auth.users : e-mails identiques après normalisation (trim + minuscules), comptes à fusionner : %', colliding;
  END IF;
END
$$;

CREATE TABLE auth.user_personal_data (
  user_id integer PRIMARY KEY REFERENCES auth.users(_id) ON DELETE CASCADE,
  key_version smallint NOT NULL DEFAULT 1,
  email text NOT NULL,
  email_index text NOT NULL,
  firstname text,
  lastname text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX user_personal_data_email_index_key ON auth.user_personal_data (email_index);
CREATE INDEX user_personal_data_key_version_idx ON auth.user_personal_data (key_version);

INSERT INTO auth.user_personal_data (user_id, key_version, email, email_index, firstname, lastname)
SELECT _id, 1, email, lower(trim(email)), firstname, lastname
FROM auth.users;

ALTER TABLE auth.users ALTER COLUMN email DROP NOT NULL;

-- Transition : un pod de la version précédente écrit encore email, firstname, lastname dans auth.users.
-- Le déclencheur reporte ces écritures en clair (version 1) ; `user:reencrypt` les rechiffre puis vide les colonnes.
-- Il ne se déclenche pas pour le code courant (email NULL) ni pour le vidage. À supprimer avec les colonnes d'origine.
CREATE FUNCTION auth.sync_legacy_personal_data() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO auth.user_personal_data (user_id, key_version, email, email_index, firstname, lastname)
  VALUES (NEW._id, 1, NEW.email, lower(trim(NEW.email)), NEW.firstname, NEW.lastname)
  ON CONFLICT (user_id) DO UPDATE SET
    key_version = 1, email = excluded.email, email_index = excluded.email_index,
    firstname = excluded.firstname, lastname = excluded.lastname, updated_at = now();
  RETURN NULL;
END
$$;

CREATE TRIGGER users_sync_legacy_personal_data
AFTER INSERT OR UPDATE OF email, firstname, lastname ON auth.users
FOR EACH ROW WHEN (NEW.email IS NOT NULL)
EXECUTE FUNCTION auth.sync_legacy_personal_data();
