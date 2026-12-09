-- Pliage des libellés pour la recherche de territoires : même table que foldText (externalCampaignTerritorySearch.ts).
CREATE FUNCTION geo.fold_label(label text) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT translate(
    replace(replace(replace(lower(replace(label, 'İ', 'i')), 'œ', 'oe'), 'æ', 'ae'), 'ß', 'ss'),
    'àâäáãåçéèêëíìîïñóòôöõúùûüýÿłđøōāīūı',
    'aaaaaaceeeeiiiinooooouuuuyyldooaiui'
  )
$$;

-- Recherche de territoires de l'API (v3.6) : un libellé par (type, code), libellés déjà pliés et indexés.
CREATE TABLE geo.territory_search (
  type         text NOT NULL,
  code         text NOT NULL,
  label        text NOT NULL,
  label_folded text GENERATED ALWAYS AS (geo.fold_label(label)) STORED,
  words        text GENERATED ALWAYS AS (btrim(regexp_replace(geo.fold_label(label), '[^[:alnum:]]+', ' ', 'g'))) STORED,
  ts           tsvector GENERATED ALWAYS AS (to_tsvector('simple', geo.fold_label(label))) STORED,
  millesime    smallint,
  PRIMARY KEY (type, code)
);

CREATE INDEX territory_search_ts_idx ON geo.territory_search USING gin (ts);

-- Reconstruit tout le contenu (millésime le plus récent + territoires RPC) en une transaction.
CREATE FUNCTION geo.refresh_territory_search() RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  y smallint := geo.get_latest_millesime();
BEGIN
  DELETE FROM geo.territory_search;

  INSERT INTO geo.territory_search (type, code, label, millesime)
  SELECT 'com', com, min(l_com), y FROM geo.perimeters
    WHERE year = y AND l_com IS NOT NULL AND com ~ '^([0-9]{5}|2[AB][0-9]{3})$' GROUP BY com
  UNION ALL
  SELECT 'epci', epci, min(l_epci), y FROM geo.perimeters
    WHERE year = y AND l_epci IS NOT NULL AND epci ~ '^[0-9]{9}$' GROUP BY epci
  UNION ALL
  SELECT 'aom', aom, min(l_aom), y FROM geo.perimeters
    WHERE year = y AND l_aom IS NOT NULL AND aom ~ '^[0-9]{9}$' GROUP BY aom
  UNION ALL
  SELECT 'dep', dep, min(l_dep), y FROM geo.perimeters
    WHERE year = y AND l_dep IS NOT NULL AND dep ~ '^([0-9]{2}|2[AB]|97[1-6])$' GROUP BY dep
  UNION ALL
  SELECT 'reg', reg, min(l_reg), y FROM geo.perimeters
    WHERE year = y AND l_reg IS NOT NULL AND reg ~ '^[0-9]{2}$' GROUP BY reg
  UNION ALL
  SELECT 'country', country, min(l_country), y FROM geo.perimeters
    WHERE year = y AND l_country IS NOT NULL AND country ~ '^(XXXXX|99[0-9]{3})$' AND country <> '99100' GROUP BY country;

  INSERT INTO geo.territory_search (type, code, label)
  SELECT 'custom', _id::text, name FROM territory.territory_group
  WHERE deleted_at IS NULL AND _id::text ~ '^[1-9][0-9]{0,8}$';
END;
$$;

-- Les territoires RPC suivent leur table : création, renommage, suppression logique ou physique.
CREATE FUNCTION territory.sync_territory_search() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP <> 'INSERT' THEN
    DELETE FROM geo.territory_search WHERE type = 'custom' AND code = OLD._id::text;
  END IF;
  IF TG_OP <> 'DELETE' AND NEW.deleted_at IS NULL AND NEW._id::text ~ '^[1-9][0-9]{0,8}$' THEN
    INSERT INTO geo.territory_search (type, code, label) VALUES ('custom', NEW._id::text, NEW.name);
  END IF;
  RETURN NULL;
END;
$$;

CREATE TRIGGER territory_group_search_sync
AFTER INSERT OR UPDATE OR DELETE ON territory.territory_group
FOR EACH ROW EXECUTE FUNCTION territory.sync_territory_search();

SELECT geo.refresh_territory_search();
