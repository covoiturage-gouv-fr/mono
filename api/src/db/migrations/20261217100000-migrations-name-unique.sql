-- Un nom de migration n'est inscrit qu'une fois ; un doublon éventuel ne garde que sa première ligne.
DELETE FROM public.migrations a USING public.migrations b WHERE a.name = b.name AND a.id > b.id;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint WHERE conrelid = 'public.migrations'::regclass AND conname = 'migrations_name_key'
  ) THEN
    ALTER TABLE public.migrations ADD CONSTRAINT migrations_name_key UNIQUE (name);
  END IF;
END
$$;
