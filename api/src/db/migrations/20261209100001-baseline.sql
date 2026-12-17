-- Baseline : schéma de la prod au 2026-12-17 (après /20261209100000-create-territory-search), remplace les migrations historiques.
-- Jouée seulement sur une base vide ; sur une base existante, le migrator la marque comme jouée.
-- Extensions : versions de la prod dans le README de src/db. Schéma geo : structure créée par les migrations historiques (contenu chargé par geo-import).

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: anomaly; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA anomaly;


--
-- Name: application; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA application;


--
-- Name: auth; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA auth;


--
-- Name: carpool_v2; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA carpool_v2;


--
-- Name: cee; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA cee;


--
-- Name: certificate; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA certificate;


--
-- Name: common; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA common;


--
-- Name: company; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA company;


--
-- Name: dashboard_stats; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA dashboard_stats;


--
-- Name: dlk_export; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA dlk_export;


--
-- Name: export; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA export;


--
-- Name: fraud; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA fraud;


--
-- Name: fraudcheck; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA fraudcheck;


--
-- Name: geo; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA geo;


--
-- Name: geo_stats; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA geo_stats;


--
-- Name: honor; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA honor;


--
-- Name: observatoire_stats; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA observatoire_stats;


--
-- Name: observatory; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA observatory;


--
-- Name: operator; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA operator;


--
-- Name: policy; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA policy;


--
-- Name: territory; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA territory;


--
-- Name: btree_gist; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS btree_gist WITH SCHEMA public;


--
-- Name: h3; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS h3 WITH SCHEMA public;


--
-- Name: intarray; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS intarray WITH SCHEMA public;


--
-- Name: pgcrypto; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public;


--
-- Name: postgis; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS postgis WITH SCHEMA public;


--
-- Name: tablefunc; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS tablefunc WITH SCHEMA public;


--
-- Name: unaccent; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS unaccent WITH SCHEMA public;


--
-- Name: uuid-ossp; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS "uuid-ossp" WITH SCHEMA public;


--
-- Name: carpool_acquisition_status_enum; Type: TYPE; Schema: carpool_v2; Owner: -
--

CREATE TYPE carpool_v2.carpool_acquisition_status_enum AS ENUM (
    'received',
    'updated',
    'processed',
    'failed',
    'canceled',
    'expired',
    'terms_violation_error'
);


--
-- Name: carpool_anomaly_status_enum; Type: TYPE; Schema: carpool_v2; Owner: -
--

CREATE TYPE carpool_v2.carpool_anomaly_status_enum AS ENUM (
    'pending',
    'passed',
    'failed'
);


--
-- Name: carpool_fraud_status_enum; Type: TYPE; Schema: carpool_v2; Owner: -
--

CREATE TYPE carpool_v2.carpool_fraud_status_enum AS ENUM (
    'pending',
    'passed',
    'failed'
);


--
-- Name: application_error_enum; Type: TYPE; Schema: cee; Owner: -
--

CREATE TYPE cee.application_error_enum AS ENUM (
    'validation',
    'date',
    'non-eligible',
    'conflict'
);


--
-- Name: journey_type_enum; Type: TYPE; Schema: cee; Owner: -
--

CREATE TYPE cee.journey_type_enum AS ENUM (
    'short',
    'long'
);


--
-- Name: status_enum; Type: TYPE; Schema: fraudcheck; Owner: -
--

CREATE TYPE fraudcheck.status_enum AS ENUM (
    'pending',
    'done',
    'error'
);


--
-- Name: result; Type: TYPE; Schema: fraudcheck; Owner: -
--

CREATE TYPE fraudcheck.result AS (
	method character varying(128),
	status fraudcheck.status_enum,
	karma double precision,
	meta json
);


--
-- Name: monthly_distribution_direction_enum; Type: TYPE; Schema: observatory; Owner: -
--

CREATE TYPE observatory.monthly_distribution_direction_enum AS ENUM (
    'from',
    'to'
);


--
-- Name: monthly_distribution_type_enum; Type: TYPE; Schema: observatory; Owner: -
--

CREATE TYPE observatory.monthly_distribution_type_enum AS ENUM (
    'arr',
    'com',
    'epci',
    'aom',
    'dep',
    'reg',
    'country'
);


--
-- Name: monthly_flux_type_enum; Type: TYPE; Schema: observatory; Owner: -
--

CREATE TYPE observatory.monthly_flux_type_enum AS ENUM (
    'arr',
    'com',
    'epci',
    'aom',
    'dep',
    'reg',
    'country'
);


--
-- Name: monthly_occupation_type_enum; Type: TYPE; Schema: observatory; Owner: -
--

CREATE TYPE observatory.monthly_occupation_type_enum AS ENUM (
    'arr',
    'com',
    'epci',
    'aom',
    'dep',
    'reg',
    'country'
);


--
-- Name: incentive_state_enum; Type: TYPE; Schema: policy; Owner: -
--

CREATE TYPE policy.incentive_state_enum AS ENUM (
    'regular',
    'null',
    'disabled'
);


--
-- Name: incentive_status_enum; Type: TYPE; Schema: policy; Owner: -
--

CREATE TYPE policy.incentive_status_enum AS ENUM (
    'draft',
    'pending',
    'validated',
    'warning',
    'error'
);


--
-- Name: policy_status_enum; Type: TYPE; Schema: policy; Owner: -
--

CREATE TYPE policy.policy_status_enum AS ENUM (
    'template',
    'draft',
    'active',
    'finished'
);


--
-- Name: policy_unit_enum; Type: TYPE; Schema: policy; Owner: -
--

CREATE TYPE policy.policy_unit_enum AS ENUM (
    'euro',
    'point'
);


--
-- Name: breadcrumb; Type: TYPE; Schema: territory; Owner: -
--

CREATE TYPE territory.breadcrumb AS (
	country character varying,
	countrygroup character varying,
	district character varying,
	megalopolis character varying,
	other character varying,
	region character varying,
	state character varying,
	town character varying,
	towngroup character varying
);


--
-- Name: codes; Type: TYPE; Schema: territory; Owner: -
--

CREATE TYPE territory.codes AS (
	insee character varying[],
	postcode character varying[],
	codedep character varying[]
);


--
-- Name: territory_level_enum; Type: TYPE; Schema: territory; Owner: -
--

CREATE TYPE territory.territory_level_enum AS ENUM (
    'town',
    'towngroup',
    'district',
    'megalopolis',
    'region',
    'state',
    'country',
    'countrygroup',
    'other'
);


--
-- Name: view; Type: TYPE; Schema: territory; Owner: -
--

CREATE TYPE territory.view AS (
	_id integer,
	active boolean,
	activable boolean,
	level territory.territory_level_enum,
	parents integer[],
	children integer[],
	ancestors integer[],
	descendants integer[],
	insee character varying[],
	postcode character varying[],
	codedep character varying[],
	breadcrumb territory.breadcrumb
);


--
-- Name: result_array_to_json(fraudcheck.result[]); Type: FUNCTION; Schema: fraudcheck; Owner: -
--

CREATE FUNCTION fraudcheck.result_array_to_json(_ti fraudcheck.result[]) RETURNS json
    LANGUAGE sql
    AS $_$
  select json_agg(fraudcheck.result_to_json(data)) FROM UNNEST($1) as data;
$_$;


--
-- Name: CAST (fraudcheck.result[] AS json); Type: CAST; Schema: -; Owner: -
--

CREATE CAST (fraudcheck.result[] AS json) WITH FUNCTION fraudcheck.result_array_to_json(fraudcheck.result[]) AS ASSIGNMENT;


--
-- Name: breadcrumb_to_json(territory.breadcrumb); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.breadcrumb_to_json(bc territory.breadcrumb) RETURNS json
    LANGUAGE sql
    AS $_$
  select json_build_object(
    'country', $1.country
  , 'countrygroup', $1.countrygroup
  , 'district', $1.district
  , 'megalopolis', $1.megalopolis
  , 'other', $1.other
  , 'region', $1.region
  , 'state', $1.state
  , 'town', $1.town
  , 'towngroup', $1.towngroup
 
  );
$_$;


--
-- Name: CAST (territory.breadcrumb AS json); Type: CAST; Schema: -; Owner: -
--

CREATE CAST (territory.breadcrumb AS json) WITH FUNCTION public.breadcrumb_to_json(territory.breadcrumb) AS ASSIGNMENT;


--
-- Name: json_to_result_array(json); Type: FUNCTION; Schema: fraudcheck; Owner: -
--

CREATE FUNCTION fraudcheck.json_to_result_array(_ti json) RETURNS fraudcheck.result[]
    LANGUAGE sql
    AS $_$
	select array_agg(fraudcheck.json_to_result(value)) from json_array_elements($1)
$_$;


--
-- Name: CAST (json AS fraudcheck.result[]); Type: CAST; Schema: -; Owner: -
--

CREATE CAST (json AS fraudcheck.result[]) WITH FUNCTION fraudcheck.json_to_result_array(json) AS ASSIGNMENT;


--
-- Name: json_to_breadcrumb(json); Type: FUNCTION; Schema: public; Owner: -
--

CREATE FUNCTION public.json_to_breadcrumb(bc json) RETURNS territory.breadcrumb
    LANGUAGE sql
    AS $_$
  select ROW(
    $1->>'country',
    $1->>'countrygroup',
    $1->>'district',
    $1->>'megalopolis',
    $1->>'other',
    $1->>'region',
    $1->>'state',
    $1->>'town',
    $1->>'towngroup')::territory.breadcrumb;
$_$;


--
-- Name: CAST (json AS territory.breadcrumb); Type: CAST; Schema: -; Owner: -
--

CREATE CAST (json AS territory.breadcrumb) WITH FUNCTION public.json_to_breadcrumb(json) AS ASSIGNMENT;


--
-- Name: json_to_result(json); Type: FUNCTION; Schema: fraudcheck; Owner: -
--

CREATE FUNCTION fraudcheck.json_to_result(_ti json) RETURNS fraudcheck.result
    LANGUAGE sql
    AS $_$
  select ROW(
    $1->>'method',
    ($1->>'status')::fraudcheck.status_enum,
    ($1->>'karma')::float,
    ($1->>'meta')::json)::fraudcheck.result;
$_$;


--
-- Name: CAST (json AS fraudcheck.result); Type: CAST; Schema: -; Owner: -
--

CREATE CAST (json AS fraudcheck.result) WITH FUNCTION fraudcheck.json_to_result(json) AS ASSIGNMENT;


--
-- Name: result_to_json(fraudcheck.result); Type: FUNCTION; Schema: fraudcheck; Owner: -
--

CREATE FUNCTION fraudcheck.result_to_json(_ti fraudcheck.result) RETURNS json
    LANGUAGE sql
    AS $_$
  select json_build_object(
    'method', $1.method
  , 'status', $1.status
  , 'karma', $1.karma
  , 'meta', $1.meta
  );
$_$;


--
-- Name: CAST (fraudcheck.result AS json); Type: CAST; Schema: -; Owner: -
--

CREATE CAST (fraudcheck.result AS json) WITH FUNCTION fraudcheck.result_to_json(fraudcheck.result) AS ASSIGNMENT;


--
-- Name: touch_updated_at(); Type: FUNCTION; Schema: common; Owner: -
--

CREATE FUNCTION common.touch_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$;


--
-- Name: fold_label(text); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.fold_label(label text) RETURNS text
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$
  SELECT translate(
    replace(replace(replace(lower(replace(label, 'İ', 'i')), 'œ', 'oe'), 'æ', 'ae'), 'ß', 'ss'),
    'àâäáãåçéèêëíìîïñóòôöõúùûüýÿłđøōāīūı',
    'aaaaaaceeeeiiiinooooouuuuyyldooaiui'
  )
$$;


--
-- Name: get_arr_by_selectors(character varying[], character varying[], smallint); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_arr_by_selectors(types character varying[], codes character varying[], year smallint) RETURNS TABLE(selector_type character varying, selector_value character varying, arr character varying)
    LANGUAGE sql STABLE
    AS $_$
  SELECT s.selector_type, s.selector_value, p.arr
  FROM unnest($1, $2) AS s(selector_type, selector_value)
  JOIN geo.perimeters p
    ON p.year = $3
    AND s.selector_value = CASE s.selector_type
      WHEN 'arr' THEN p.arr
      WHEN 'com' THEN p.com
      WHEN 'epci' THEN p.epci
      WHEN 'aom' THEN p.aom
      WHEN 'dep' THEN p.dep
      WHEN 'reg' THEN p.reg
    END
$_$;


--
-- Name: get_by_code(character varying, smallint); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_by_code(code character varying, year smallint) RETURNS TABLE(year smallint, l_arr character varying, arr character varying, l_com character varying, com character varying, l_epci character varying, epci character varying, l_dep character varying, dep character varying, l_reg character varying, reg character varying, l_country character varying, country character varying, l_aom character varying, aom character varying, l_reseau character varying, reseau integer, pop integer, surface real)
    LANGUAGE sql
    AS $_$
      SELECT 
        year,
        l_arr,
        arr,
        l_com,
        com,
        l_epci,
        epci,
        l_dep,
        dep,
        l_reg,
        reg,
        l_country,
        country,
        l_aom,
        aom,
        l_reseau,
        reseau,
        pop,
        surface
      FROM geo.perimeters
      WHERE
        arr = $1 AND
        year = $2
      LIMIT 1
    $_$;


--
-- Name: get_by_point(double precision, double precision, smallint); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_by_point(lon double precision, lat double precision, year smallint) RETURNS TABLE(year smallint, l_arr character varying, arr character varying, l_com character varying, com character varying, l_epci character varying, epci character varying, l_dep character varying, dep character varying, l_reg character varying, reg character varying, l_country character varying, country character varying, l_aom character varying, aom character varying, l_reseau character varying, reseau integer, pop integer, surface real)
    LANGUAGE sql
    AS $_$
      SELECT
        year,
        l_arr,
        arr,
        l_com,
        com,
        l_epci,
        epci,
        l_dep,
        dep,
        l_reg,
        reg,
        l_country,
        country,
        l_aom,
        aom,
        l_reseau,
        reseau,
        pop,
        surface
      FROM geo.perimeters
      WHERE
        geom IS NOT NULL
        AND year = $3 
        AND ST_WITHIN(ST_SETSRID(ST_POINT($1, $2), '4326'), geom)
      ORDER BY year DESC, surface ASC
      LIMIT 1
    $_$;


--
-- Name: get_closest_com(double precision, double precision, integer); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_closest_com(lon double precision, lat double precision, buffer integer DEFAULT 1000) RETURNS TABLE(year smallint, l_arr character varying, arr character varying, l_com character varying, com character varying, l_epci character varying, epci character varying, l_dep character varying, dep character varying, l_reg character varying, reg character varying, l_country character varying, country character varying, l_aom character varying, aom character varying, l_reseau character varying, reseau integer, pop integer, surface real, distance double precision)
    LANGUAGE sql STABLE
    AS $_$
    SELECT
      year,
      l_arr,
      arr,
      l_com,
      com,
      l_epci,
      epci,
      l_dep,
      dep,
      l_reg,
      reg,
      l_country,
      country,
      l_aom,
      aom,
      l_reseau,
      reseau,
      pop,
      surface,
      st_distance(ST_SetSRID(ST_Point($1, $2),'4326'),geom) as distance
    FROM geo.perimeters
    WHERE
      geom IS NOT NULL
      AND arr <> 'XXXXX'
      AND arr <> '99100'
      AND (country = 'XXXXX' OR country = '99100')
      AND
      ST_Intersects(ST_Buffer(ST_Transform(ST_SetSRID(ST_Point($1, $2),'4326'),2154),$3),ST_Transform(geom,2154))
    ORDER BY year DESC, distance ASC
    LIMIT 1
  $_$;


--
-- Name: get_closest_country(double precision, double precision); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_closest_country(lon double precision, lat double precision) RETURNS TABLE(year smallint, l_arr character varying, arr character varying, l_com character varying, com character varying, l_epci character varying, epci character varying, l_dep character varying, dep character varying, l_reg character varying, reg character varying, l_country character varying, country character varying, l_aom character varying, aom character varying, l_reseau character varying, reseau integer, pop integer, surface real)
    LANGUAGE sql STABLE
    AS $_$
    SELECT
      year,
      l_arr,
      arr,
      l_com,
      com,
      l_epci,
      epci,
      l_dep,
      dep,
      l_reg,
      reg,
      l_country,
      country,
      l_aom,
      aom,
      l_reseau,
      reseau,
      pop,
      surface
    FROM geo.perimeters
    WHERE
      geom IS NOT NULL
      AND country <> 'XXXXX'
      AND country <> '99100'
      AND
      ST_Intersects(ST_Buffer(ST_Transform(ST_SetSRID(ST_Point($1, $2),'4326'),2154),1000),ST_Transform(geom,2154))
    ORDER BY year DESC
    LIMIT 1
  $_$;


--
-- Name: get_closest_country_with_distance(double precision, double precision, integer); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_closest_country_with_distance(lon double precision, lat double precision, buffer integer DEFAULT 10000) RETURNS TABLE(year smallint, l_arr character varying, arr character varying, l_com character varying, com character varying, l_epci character varying, epci character varying, l_dep character varying, dep character varying, l_reg character varying, reg character varying, l_country character varying, country character varying, l_aom character varying, aom character varying, l_reseau character varying, reseau integer, pop integer, surface real, distance double precision)
    LANGUAGE sql STABLE
    AS $_$
    SELECT
      year,
      l_arr,
      arr,
      l_com,
      com,
      l_epci,
      epci,
      l_dep,
      dep,
      l_reg,
      reg,
      l_country,
      country,
      l_aom,
      aom,
      l_reseau,
      reseau,
      pop,
      surface,
      st_distance(ST_SetSRID(ST_Point($1, $2),'4326'),geom) as distance
    FROM geo.perimeters
    WHERE
      geom IS NOT NULL
      AND country <> 'XXXXX' 
      AND country <> '99100'
      AND com IS NULL
      AND
      ST_Intersects(ST_Buffer(ST_Transform(ST_SetSRID(ST_Point($1, $2),'4326'),2154),$3),ST_Transform(geom,2154))
    ORDER BY year DESC, distance ASC
    LIMIT 1
  $_$;


--
-- Name: get_latest_by_code(character varying); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_latest_by_code(code character varying) RETURNS TABLE(year smallint, l_arr character varying, arr character varying, l_com character varying, com character varying, l_epci character varying, epci character varying, l_dep character varying, dep character varying, l_reg character varying, reg character varying, l_country character varying, country character varying, l_aom character varying, aom character varying, l_reseau character varying, reseau integer, pop integer, surface real)
    LANGUAGE sql
    AS $_$
      SELECT 
        year,
        l_arr,
        arr,
        l_com,
        com,
        l_epci,
        epci,
        l_dep,
        dep,
        l_reg,
        reg,
        l_country,
        country,
        l_aom,
        aom,
        l_reseau,
        reseau,
        pop,
        surface
      FROM geo.perimeters
      WHERE
        arr = $1
      ORDER BY year DESC
      LIMIT 1
    $_$;


--
-- Name: get_latest_by_point(double precision, double precision); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_latest_by_point(lon double precision, lat double precision) RETURNS TABLE(year smallint, l_arr character varying, arr character varying, l_com character varying, com character varying, l_epci character varying, epci character varying, l_dep character varying, dep character varying, l_reg character varying, reg character varying, l_country character varying, country character varying, l_aom character varying, aom character varying, l_reseau character varying, reseau integer, pop integer, surface real)
    LANGUAGE sql
    AS $_$
      SELECT
        year,
        l_arr,
        arr,
        l_com,
        com,
        l_epci,
        epci,
        l_dep,
        dep,
        l_reg,
        reg,
        l_country,
        country,
        l_aom,
        aom,
        l_reseau,
        reseau,
        pop,
        surface
      FROM geo.perimeters
      WHERE
        geom IS NOT NULL 
        AND ST_WITHIN(ST_SETSRID(ST_POINT($1, $2), '4326'), geom)
      ORDER BY year DESC, surface ASC
      LIMIT 1
    $_$;


--
-- Name: get_latest_millesime(); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_latest_millesime() RETURNS smallint
    LANGUAGE sql
    AS $$
      SELECT 
        max(year)
      FROM geo.perimeters
    $$;


--
-- Name: get_latest_millesime_or(smallint); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.get_latest_millesime_or(l smallint) RETURNS smallint
    LANGUAGE sql
    AS $_$
      SELECT max(year) as year FROM geo.perimeters WHERE year = $1
      UNION ALL
      SELECT max(year) as year FROM geo.perimeters
      ORDER BY year
      LIMIT 1
    $_$;


--
-- Name: refresh_territory_search(); Type: FUNCTION; Schema: geo; Owner: -
--

CREATE FUNCTION geo.refresh_territory_search() RETURNS void
    LANGUAGE plpgsql
    AS $_$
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
$_$;


--
-- Name: fill_rate(text, text); Type: FUNCTION; Schema: observatoire_stats; Owner: -
--

CREATE FUNCTION observatoire_stats.fill_rate(_schema_name text, _table_name text) RETURNS TABLE(out_column_name text, fill_rate numeric)
    LANGUAGE plpgsql
    AS $$
DECLARE
    col RECORD;
    total_rows INTEGER;
    query TEXT;
BEGIN
    -- Compter le nombre total de lignes dans la table
    EXECUTE format('SELECT COUNT(*) FROM %I.%I', _schema_name, _table_name) INTO total_rows;

    -- Boucle sur chaque colonne nullable de la table
    FOR col IN
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = _schema_name
          AND table_name = _table_name
          AND is_nullable = 'YES'
    LOOP
        -- Construire une requête dynamique pour calculer le taux de remplissage pour chaque colonne
        query := format('
            SELECT %L AS out_column_name, 
                   (COUNT(%I) * 100.0 / %s) AS fill_rate
            FROM %I.%I', col.column_name, col.column_name, total_rows, _schema_name, _table_name);

        -- Exécuter la requête dynamique et retourner le résultat
        RETURN QUERY EXECUTE query;
    END LOOP;

    -- Si aucune colonne n'est trouvée, retourner une table vide
    RETURN;
END;
$$;


--
-- Name: first_fill_dates(text, text, text); Type: FUNCTION; Schema: observatoire_stats; Owner: -
--

CREATE FUNCTION observatoire_stats.first_fill_dates(_schema_name text, _table_name text, _date_column text) RETURNS TABLE(out_column_name text, first_filled_date timestamp with time zone)
    LANGUAGE plpgsql
    AS $$
DECLARE
    col RECORD;
    query TEXT;
    date_column_exists BOOLEAN;
BEGIN
    -- Vérifier que la colonne de date spécifiée existe dans la table
    SELECT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = _schema_name
          AND table_name = _table_name
          AND column_name = _date_column
    ) INTO date_column_exists;

    IF NOT date_column_exists THEN
        RAISE EXCEPTION 'La colonne "%" est manquante dans la table %.%', _date_column, _schema_name, _table_name;
    END IF;

    -- Boucle sur chaque colonne nullable de la table
    FOR col IN
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = _schema_name
          AND table_name = _table_name
          AND is_nullable = 'YES'
    LOOP
        -- Construire une requête dynamique pour chaque colonne
        query := format('
            SELECT %L AS out_column_name, MIN(%I) AS first_filled_date
            FROM %I.%I
            WHERE %I IS NOT NULL', col.column_name, _date_column, _schema_name, _table_name, col.column_name);

        -- Exécuter la requête dynamique et retourner le résultat
        RETURN QUERY EXECUTE query;
    END LOOP;
END;
$$;


--
-- Name: insert_monthly_distribution(integer, integer); Type: PROCEDURE; Schema: observatory; Owner: -
--

CREATE PROCEDURE observatory.insert_monthly_distribution(IN year integer, IN month integer)
    LANGUAGE plpgsql
    AS $_$
  DECLARE
  sql text;
  BEGIN
  sql := '
  CREATE TEMP TABLE temp_distribution as (
    WITH perim as (
      SELECT territory,
      l_territory,
      type
      FROM geo.perimeters_centroid
      WHERE year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
      UNION ALL
      SELECT territory,
      l_territory,
      ''com'' as type
      FROM geo.perimeters_centroid
      WHERE year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
      AND type = ''country''
      AND territory <>''XXXXX''
    ),
    triplist as (
      SELECT 
      a.acquisition_id AS journey_id,
      a.trip_id,
      CASE WHEN a.start_geo_code ~ ''^97[1-2]'' THEN a.datetime::timestamptz AT TIME ZONE ''America/Guadeloupe''
        WHEN a.start_geo_code ~ ''^973'' THEN a.datetime::timestamptz AT TIME ZONE ''America/Guyana''
        WHEN a.start_geo_code ~ ''^974'' THEN a.datetime::timestamptz AT TIME ZONE ''Indian/Reunion''
        WHEN a.start_geo_code ~ ''^976'' THEN a.datetime::timestamptz AT TIME ZONE ''Indian/Mayotte''
        ELSE a.datetime::timestamptz AT TIME ZONE ''Europe/Paris'' 
      END AS journey_start_datetime,
      st_x(a.start_position::geometry)::numeric AS journey_start_lon,
      st_y(a.start_position::geometry)::numeric AS journey_start_lat,
      cts.arr AS journey_start_insee,
      CASE WHEN a.start_geo_code ~ ''^97[1-2]'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''America/Guadeloupe''
        WHEN a.start_geo_code ~ ''^973'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''America/Guyana''
        WHEN a.start_geo_code ~ ''^974'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''Indian/Reunion''
        WHEN a.start_geo_code ~ ''^976'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''Indian/Mayotte''
        ELSE (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''Europe/Paris'' 
      END AS journey_end_datetime,
      st_x(a.end_position::geometry)::numeric AS journey_end_lon,
      st_y(a.end_position::geometry)::numeric AS journey_end_lat,
      cte.arr AS journey_end_insee,
      CASE
        WHEN a.distance IS NOT NULL THEN a.distance
        ELSE (a.meta ->> ''calc_distance''::text)::integer
      END AS journey_distance,
      CASE
        WHEN a.duration IS NOT NULL THEN a.duration
        ELSE (a.meta ->> ''calc_duration''::text)::integer
      END AS journey_duration,
      b.name AS operator,
      a.operator_class,
      a.seats AS passenger_seats,
      f.incentive AS passenger_incentive_raw,
      d.incentive_raw AS passenger_incentive_rpc_raw,
      g.incentive AS driver_incentive_raw,
      e.incentive_raw AS driver_incentive_rpc_raw
    FROM carpool.carpools a
      JOIN operator.operators b ON b._id = a.operator_id
      LEFT JOIN carpool.carpools c ON c.acquisition_id = a.acquisition_id AND c.is_driver = true
      LEFT JOIN geo.perimeters cts ON cts.arr::text = a.start_geo_code::text AND cts.year = geo.get_latest_millesime_or(date_part(''year''::text, a.datetime)::smallint)
      LEFT JOIN geo.perimeters cte ON cte.arr::text = a.end_geo_code::text AND cte.year = geo.get_latest_millesime_or(date_part(''year''::text, a.datetime)::smallint),
      LATERAL ( WITH data AS (
                  SELECT pi.policy_id,
                      sum(pi.amount) AS amount
                    FROM policy.incentives pi
                    WHERE pi.carpool_id = a._id AND pi.status = ''validated''::policy.incentive_status_enum
                    GROUP BY pi.policy_id
                  ), incentive AS (
                  SELECT data.policy_id,
                      ROW(cc.siret, data.amount::integer, pp.unit::character varying, data.policy_id, pp.name, ''incentive''::character varying) AS value,
                      data.amount,
                          CASE
                              WHEN pp.unit = ''point''::policy.policy_unit_enum THEN false
                              ELSE true
                          END AS financial
                    FROM data
                      LEFT JOIN policy.policies pp ON pp._id = data.policy_id
                      LEFT JOIN territory.territories tt ON pp.territory_id = tt._id
                      LEFT JOIN company.companies cc ON cc._id = tt.company_id
                  )
          SELECT array_agg(incentive.value) AS incentive_raw,
              sum(incentive.amount) AS incentive_sum,
              sum(incentive.amount) FILTER (WHERE incentive.financial IS TRUE) AS incentive_financial_sum,
              array_agg(incentive.policy_id) AS policy_id
            FROM incentive) as d,
      LATERAL ( WITH data AS (
                  SELECT pi.policy_id,
                      sum(pi.amount) AS amount
                    FROM policy.incentives pi
                    WHERE pi.carpool_id = c._id AND pi.status = ''validated''::policy.incentive_status_enum
                    GROUP BY pi.policy_id
                  ), incentive AS (
                  SELECT data.policy_id,
                      ROW(cc.siret, data.amount::integer, pp.unit::character varying, data.policy_id, pp.name, ''incentive''::character varying) AS value,
                      data.amount,
                          CASE
                              WHEN pp.unit = ''point''::policy.policy_unit_enum THEN false
                              ELSE true
                          END AS financial
                    FROM data
                      LEFT JOIN policy.policies pp ON pp._id = data.policy_id
                      LEFT JOIN territory.territories tt ON pp.territory_id = tt._id
                      LEFT JOIN company.companies cc ON cc._id = tt.company_id
                  )
          SELECT array_agg(incentive.value) AS incentive_raw,
              sum(incentive.amount) AS incentive_sum,
              sum(incentive.amount) FILTER (WHERE incentive.financial IS TRUE) AS incentive_financial_sum,
              array_agg(incentive.policy_id) AS policy_id
            FROM incentive) as e,
      LATERAL ( SELECT array_agg(json_array_elements.value) AS incentive
            FROM json_array_elements(a.meta -> ''payments''::text) json_array_elements(value)) as f,
      LATERAL ( SELECT array_agg(json_array_elements.value) AS incentive
            FROM json_array_elements(c.meta -> ''payments''::text) json_array_elements(value)) as g
      WHERE a.is_driver = false
      AND a.status = ''ok''
      AND date_part(''year'', a.datetime::timestamptz AT TIME ZONE ''UTC'') = '|| $1 ||'
      AND date_part(''month'', a.datetime::timestamptz AT TIME ZONE ''UTC'') = '|| $2 ||'
    ),
    journeys as (
      SELECT 
      journey_id,
      journey_start_insee as insee,
      ''from'' as direction,
      date_part(''hour'', journey_start_datetime::timestamptz AT TIME ZONE ''UTC'') as hour,
      CASE WHEN journey_distance < 10000 then ''0-10''
        WHEN (journey_distance >= 10000 AND journey_distance < 20000) THEN ''10-20''
        WHEN (journey_distance >= 20000 AND journey_distance < 30000) THEN ''20-30''
        WHEN (journey_distance >= 30000 AND journey_distance < 40000) THEN ''30-40''
        WHEN (journey_distance >= 40000 AND journey_distance < 50000) THEN ''40-50''
      ELSE ''>50'' END as dist_classes
      FROM triplist
      UNION ALL
      SELECT
      journey_id,
      journey_end_insee as insee,
      ''to'' as direction,
      date_part(''hour'', journey_start_datetime::timestamptz AT TIME ZONE ''UTC'') as hour,
      CASE WHEN journey_distance < 10000 then ''0-10''
        WHEN (journey_distance >= 10000 AND journey_distance < 20000) THEN ''10-20''
        WHEN (journey_distance >= 20000 AND journey_distance < 30000) THEN ''20-30''
        WHEN (journey_distance >= 30000 AND journey_distance < 40000) THEN ''30-40''
        WHEN (journey_distance >= 40000 AND journey_distance < 50000) THEN ''40-50''
      ELSE ''>50'' END as dist_classes
      FROM triplist
    ),
    sum_hours as(
      SELECT 
      territory,
      ''com'' as type,
      direction,
      json_agg(json_build_object(''hour'',hour,''journeys'',journeys)) as hours
      FROM (
        SELECT
        insee as territory,
        direction,
        hour,
        COUNT(*) AS journeys
        FROM	journeys
        GROUP BY insee,direction,hour
		HAVING insee IS NOT NULL
        ORDER BY insee,direction,hour
      ) t
      GROUP BY territory, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''hour'',hour,''journeys'',journeys)) as hours
      FROM (
        SELECT
        b.epci as territory,
        ''epci'' as type,
        a.direction,
        a.hour,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.epci, a.direction, a.hour
        HAVING b.epci IS NOT NULL
        ORDER BY b.epci, a.direction, a.hour
      ) t
      GROUP BY territory, type, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''hour'',hour,''journeys'',journeys)) as hours
      FROM (
        SELECT
        b.aom as territory,
        ''aom'' as type,
        a.direction,
        a.hour,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.aom, a.direction, a.hour
        HAVING b.aom IS NOT NULL
        ORDER BY b.aom, a.direction, a.hour
      ) t
      GROUP BY territory, type, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''hour'',hour,''journeys'',journeys)) as hours
      FROM (
        SELECT
        b.dep as territory,
        ''dep'' as type,
        a.direction,
        a.hour,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.dep, a.direction, a.hour
        HAVING b.dep IS NOT NULL
        ORDER BY b.dep, a.direction, a.hour
      ) t
      GROUP BY territory, type, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''hour'',hour,''journeys'',journeys)) as hours
      FROM (
        SELECT
        b.reg as territory,
        ''reg'' as type,
        a.direction,
        a.hour,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.reg, a.direction, a.hour
        HAVING b.reg IS NOT NULL
        ORDER BY b.reg, a.direction, a.hour
      ) t
      GROUP BY territory, type, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''hour'',hour,''journeys'',journeys)) as hours
      FROM (
        SELECT
        b.country as territory,
        ''country'' as type,
        a.direction,
        a.hour,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.country, a.direction, a.hour
        HAVING b.country IS NOT NULL
        ORDER BY b.country, a.direction, a.hour
      ) t
      GROUP BY territory, type, direction
    ),
    sum_distances as (
      SELECT 
      territory,
      ''com'' as type,
      direction,
      json_agg(json_build_object(''dist_classes'',dist_classes,''journeys'',journeys)) as distances
      FROM (
        SELECT
        insee as territory,
        direction,
        dist_classes,
        COUNT(*) AS journeys
        FROM	journeys
        GROUP BY insee,direction,dist_classes
        ORDER BY insee,direction,dist_classes
      ) t
      GROUP BY territory, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''dist_classes'',dist_classes,''journeys'',journeys)) as distances
      FROM (
        SELECT
        b.epci as territory,
        ''epci'' as type,
        a.direction,
        a.dist_classes,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.epci, a.direction, a.dist_classes
        HAVING b.epci IS NOT NULL
        ORDER BY b.epci, a.direction, a.dist_classes
      ) t
      GROUP BY territory, type, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''dist_classes'',dist_classes,''journeys'',journeys)) as distances
      FROM (
        SELECT
        b.aom as territory,
        ''aom'' as type,
        a.direction,
        a.dist_classes,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.aom, a.direction, a.dist_classes
        HAVING b.aom IS NOT NULL
        ORDER BY b.aom, a.direction, a.dist_classes
      ) t
      GROUP BY territory, type, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''dist_classes'',dist_classes,''journeys'',journeys)) as distances
      FROM (
        SELECT
        b.dep as territory,
        ''dep'' as type,
        a.direction,
        a.dist_classes,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.dep, a.direction, a.dist_classes
        HAVING b.dep IS NOT NULL
        ORDER BY b.dep, a.direction, a.dist_classes
      ) t
      GROUP BY territory, type, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''dist_classes'',dist_classes,''journeys'',journeys)) as distances
      FROM (
        SELECT
        b.reg as territory,
        ''reg'' as type,
        a.direction,
        a.dist_classes,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.reg, a.direction, a.dist_classes
        HAVING b.reg IS NOT NULL
        ORDER BY b.reg, a.direction, a.dist_classes
      ) t
      GROUP BY territory, type, direction
      UNION ALL
      SELECT
      territory,
      type,
      direction,
      json_agg(json_build_object(''dist_classes'',dist_classes,''journeys'',journeys)) as distances
      FROM (
        SELECT
        b.country as territory,
        ''country'' as type,
        a.direction,
        a.dist_classes,
        COUNT(*) AS journeys
        FROM	journeys a
        LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY b.country, a.direction, a.dist_classes
        HAVING b.country IS NOT NULL
        ORDER BY b.country, a.direction, a.dist_classes
      ) t
      GROUP BY territory, type, direction
    )
    SELECT '|| $1 ||' as year,
      '|| $2 ||' as month,
      a.territory,
      c.l_territory,
      a.type::observatory.monthly_distribution_type_enum,
      a.direction::observatory.monthly_distribution_direction_enum,
      a.hours,
      b.distances
    FROM sum_hours a
    LEFT JOIN sum_distances b on a.territory = b.territory and a.direction = b.direction and a.type = b.type
    LEFT JOIN perim c on a.territory=c.territory and a.type=c.type
    );
  ';
  EXECUTE sql;
  INSERT INTO observatory.monthly_distribution (
    year,
    month,
    territory,
    l_territory,
    type,
    direction,
    hours,
    distances
  )
  SELECT * FROM temp_distribution
  ON CONFLICT 
  ON CONSTRAINT monthly_distribution_unique_key
  DO NOTHING;
  DROP TABLE temp_distribution;
  END
$_$;


--
-- Name: insert_monthly_flux(integer, integer); Type: PROCEDURE; Schema: observatory; Owner: -
--

CREATE PROCEDURE observatory.insert_monthly_flux(IN year integer, IN month integer)
    LANGUAGE plpgsql
    AS $_$
  DECLARE
  sql text;
  BEGIN
  sql := '
    CREATE TEMP TABLE temp_flux as (
      WITH perim as (
        SELECT territory,
        l_territory,
        type,
        ROUND(st_x(geom)::numeric,6) as lng,
        ROUND(st_y(geom)::numeric,6) as lat
        FROM geo.perimeters_centroid
        WHERE year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        UNION
        SELECT territory,
        l_territory,
        ''com'' as type,
        ROUND(st_x(geom)::numeric,6) as lng,
        ROUND(st_y(geom)::numeric,6) as lat
        FROM geo.perimeters_centroid
        WHERE year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        AND type = ''country''
        AND territory <>''XXXXX''
      ),
      triplist as (
        SELECT 
        a.acquisition_id AS journey_id,
        a.trip_id,
        CASE WHEN a.start_geo_code ~ ''^97[1-2]'' THEN a.datetime::timestamptz AT TIME ZONE ''America/Guadeloupe''
          WHEN a.start_geo_code ~ ''^973'' THEN a.datetime::timestamptz AT TIME ZONE ''America/Guyana''
          WHEN a.start_geo_code ~ ''^974'' THEN a.datetime::timestamptz AT TIME ZONE ''Indian/Reunion''
          WHEN a.start_geo_code ~ ''^976'' THEN a.datetime::timestamptz AT TIME ZONE ''Indian/Mayotte''
          ELSE a.datetime::timestamptz AT TIME ZONE ''Europe/Paris'' 
        END AS journey_start_datetime,
        st_x(a.start_position::geometry)::numeric AS journey_start_lon,
        st_y(a.start_position::geometry)::numeric AS journey_start_lat,
        cts.arr AS journey_start_insee,
        CASE WHEN a.start_geo_code ~ ''^97[1-2]'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''America/Guadeloupe''
          WHEN a.start_geo_code ~ ''^973'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''America/Guyana''
          WHEN a.start_geo_code ~ ''^974'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''Indian/Reunion''
          WHEN a.start_geo_code ~ ''^976'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''Indian/Mayotte''
          ELSE (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''Europe/Paris'' 
        END AS journey_end_datetime,
        st_x(a.end_position::geometry)::numeric AS journey_end_lon,
        st_y(a.end_position::geometry)::numeric AS journey_end_lat,
        cte.arr AS journey_end_insee,
        CASE
          WHEN a.distance IS NOT NULL THEN a.distance
          ELSE (a.meta ->> ''calc_distance''::text)::integer
        END AS journey_distance,
        CASE
          WHEN a.duration IS NOT NULL THEN a.duration
          ELSE (a.meta ->> ''calc_duration''::text)::integer
        END AS journey_duration,
        b.name AS operator,
        a.operator_class,
        a.seats AS passenger_seats,
        f.incentive AS passenger_incentive_raw,
        d.incentive_raw AS passenger_incentive_rpc_raw,
        g.incentive AS driver_incentive_raw,
        e.incentive_raw AS driver_incentive_rpc_raw
      FROM carpool.carpools a
        JOIN operator.operators b ON b._id = a.operator_id
        LEFT JOIN carpool.carpools c ON c.acquisition_id = a.acquisition_id AND c.is_driver = true
        LEFT JOIN geo.perimeters cts ON cts.arr::text = a.start_geo_code::text AND cts.year = geo.get_latest_millesime_or(date_part(''year''::text, a.datetime)::smallint)
        LEFT JOIN geo.perimeters cte ON cte.arr::text = a.end_geo_code::text AND cte.year = geo.get_latest_millesime_or(date_part(''year''::text, a.datetime)::smallint),
        LATERAL ( WITH data AS (
                    SELECT pi.policy_id,
                        sum(pi.amount) AS amount
                      FROM policy.incentives pi
                      WHERE pi.carpool_id = a._id AND pi.status = ''validated''::policy.incentive_status_enum
                      GROUP BY pi.policy_id
                    ), incentive AS (
                    SELECT data.policy_id,
                        ROW(cc.siret, data.amount::integer, pp.unit::character varying, data.policy_id, pp.name, ''incentive''::character varying) AS value,
                        data.amount,
                            CASE
                                WHEN pp.unit = ''point''::policy.policy_unit_enum THEN false
                                ELSE true
                            END AS financial
                      FROM data
                        LEFT JOIN policy.policies pp ON pp._id = data.policy_id
                        LEFT JOIN territory.territories tt ON pp.territory_id = tt._id
                        LEFT JOIN company.companies cc ON cc._id = tt.company_id
                    )
            SELECT array_agg(incentive.value) AS incentive_raw,
                sum(incentive.amount) AS incentive_sum,
                sum(incentive.amount) FILTER (WHERE incentive.financial IS TRUE) AS incentive_financial_sum,
                array_agg(incentive.policy_id) AS policy_id
              FROM incentive) as d,
        LATERAL ( WITH data AS (
                    SELECT pi.policy_id,
                        sum(pi.amount) AS amount
                      FROM policy.incentives pi
                      WHERE pi.carpool_id = c._id AND pi.status = ''validated''::policy.incentive_status_enum
                      GROUP BY pi.policy_id
                    ), incentive AS (
                    SELECT data.policy_id,
                        ROW(cc.siret, data.amount::integer, pp.unit::character varying, data.policy_id, pp.name, ''incentive''::character varying) AS value,
                        data.amount,
                            CASE
                                WHEN pp.unit = ''point''::policy.policy_unit_enum THEN false
                                ELSE true
                            END AS financial
                      FROM data
                        LEFT JOIN policy.policies pp ON pp._id = data.policy_id
                        LEFT JOIN territory.territories tt ON pp.territory_id = tt._id
                        LEFT JOIN company.companies cc ON cc._id = tt.company_id
                    )
            SELECT array_agg(incentive.value) AS incentive_raw,
                sum(incentive.amount) AS incentive_sum,
                sum(incentive.amount) FILTER (WHERE incentive.financial IS TRUE) AS incentive_financial_sum,
                array_agg(incentive.policy_id) AS policy_id
              FROM incentive) as e,
        LATERAL ( SELECT array_agg(json_array_elements.value) AS incentive
              FROM json_array_elements(a.meta -> ''payments''::text) json_array_elements(value)) as f,
        LATERAL ( SELECT array_agg(json_array_elements.value) AS incentive
              FROM json_array_elements(c.meta -> ''payments''::text) json_array_elements(value)) as g
        WHERE a.is_driver = false
        AND a.status = ''ok''
        AND date_part(''year'', a.datetime::timestamptz AT TIME ZONE ''UTC'') = '|| $1 ||'
        AND date_part(''month'', a.datetime::timestamptz AT TIME ZONE ''UTC'') = '|| $2 ||'
      ),
      flux as ( 
        SELECT 
        '|| $1 ||' as year,
        '|| $2 ||' as month,
        ''com'' as type,
        LEAST(b.arr, c.arr) as territory_1,
        GREATEST(b.arr, c.arr) as territory_2,
        count(trip_id) as journeys,
        count(*) filter(
          where driver_incentive_raw is not null
          or driver_incentive_rpc_raw is not null
          or passenger_incentive_raw is not null
          or passenger_incentive_rpc_raw is not null
        ) as has_incentive,
        sum(passenger_seats) as passengers,
        round(sum(journey_distance)::numeric/1000,2) as distance,
        round(sum(journey_duration)::numeric/60,2) as duration
        FROM triplist a
        LEFT JOIN geo.perimeters b ON a.journey_start_insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        LEFT JOIN geo.perimeters c ON a.journey_end_insee=c.arr and c.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY LEAST(b.arr, c.arr), GREATEST(b.arr, c.arr)
        HAVING (LEAST(b.arr, c.arr)) IS NOT NULL OR (GREATEST(b.arr, c.arr)) IS NOT NULL
        UNION
        SELECT 
        '|| $1 ||' as year,
        '|| $2 ||' as month,
        ''epci'' as type,
        LEAST(b.epci, c.epci) as territory_1,
        GREATEST(b.epci, c.epci) as territory_2,
        count(trip_id) as journeys,
        count(*) filter(
          where driver_incentive_raw is not null
          or driver_incentive_rpc_raw is not null
          or passenger_incentive_raw is not null
          or passenger_incentive_rpc_raw is not null
        ) as has_incentive,
        sum(passenger_seats) as passengers,
        round(sum(journey_distance)::numeric/1000,2) as distance,
        round(sum(journey_duration)::numeric/60,2) as duration
        FROM triplist a
        LEFT JOIN geo.perimeters b ON a.journey_start_insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        LEFT JOIN geo.perimeters c ON a.journey_end_insee=c.arr and c.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY LEAST(b.epci, c.epci), GREATEST(b.epci, c.epci)
        HAVING (LEAST(b.epci, c.epci)) IS NOT NULL OR (GREATEST(b.epci, c.epci)) IS NOT NULL
        UNION
        SELECT 
        '|| $1 ||' as year,
        '|| $2 ||' as month,
        ''aom'' as type,
        LEAST(b.aom, c.aom) as territory_1,
        GREATEST(b.aom, c.aom) as territory_2,
        count(trip_id) as journeys,
        count(*) filter(
          where driver_incentive_raw is not null
          or driver_incentive_rpc_raw is not null
          or passenger_incentive_raw is not null
          or passenger_incentive_rpc_raw is not null
        ) as has_incentive,
        sum(passenger_seats) as passengers,
        round(sum(journey_distance)::numeric/1000,2) as distance,
        round(sum(journey_duration)::numeric/60,2) as duration
        FROM triplist a
        LEFT JOIN geo.perimeters b ON a.journey_start_insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        LEFT JOIN geo.perimeters c ON a.journey_end_insee=c.arr and c.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY LEAST(b.aom, c.aom), GREATEST(b.aom, c.aom)
        HAVING (LEAST(b.aom, c.aom)) IS NOT NULL OR (GREATEST(b.aom, c.aom)) IS NOT NULL
        UNION
        SELECT 
        '|| $1 ||' as year,
        '|| $2 ||' as month,
        ''dep'' as type,
        LEAST(b.dep, c.dep) as territory_1,
        GREATEST(b.dep, c.dep) as territory_2,
        count(trip_id) as journeys,
        count(*) filter(
          where driver_incentive_raw is not null
          or driver_incentive_rpc_raw is not null
          or passenger_incentive_raw is not null
          or passenger_incentive_rpc_raw is not null
        ) as has_incentive,
        sum(passenger_seats) as passengers,
        round(sum(journey_distance)::numeric/1000,2) as distance,
        round(sum(journey_duration)::numeric/60,2) as duration
        FROM triplist a
        LEFT JOIN geo.perimeters b ON a.journey_start_insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        LEFT JOIN geo.perimeters c ON a.journey_end_insee=c.arr and c.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY LEAST(b.dep, c.dep), GREATEST(b.dep, c.dep)
        HAVING (LEAST(b.dep, c.dep)) IS NOT NULL OR (GREATEST(b.dep, c.dep)) IS NOT NULL
        UNION
        SELECT 
        '|| $1 ||' as year,
        '|| $2 ||' as month,
        ''reg'' as type,
        LEAST(b.reg, c.reg) as territory_1,
        GREATEST(b.reg, c.reg) as territory_2,
        count(trip_id) as journeys,
        count(*) filter(
          where driver_incentive_raw is not null
          or driver_incentive_rpc_raw is not null
          or passenger_incentive_raw is not null
          or passenger_incentive_rpc_raw is not null
        ) as has_incentive,
        sum(passenger_seats) as passengers,
        round(sum(journey_distance)::numeric/1000,2) as distance,
        round(sum(journey_duration)::numeric/60,2) as duration
        FROM triplist a
        LEFT JOIN geo.perimeters b ON a.journey_start_insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        LEFT JOIN geo.perimeters c ON a.journey_end_insee=c.arr and c.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY LEAST(b.reg, c.reg), GREATEST(b.reg, c.reg)
        HAVING (LEAST(b.reg, c.reg)) IS NOT NULL OR (GREATEST(b.reg, c.reg)) IS NOT NULL
        UNION
        SELECT 
        '|| $1 ||' as year,
        '|| $2 ||' as month,
        ''country'' as type,
        LEAST(b.country, c.country) as territory_1,
        GREATEST(b.country, c.country) as territory_2,
        count(trip_id) as journeys,
        count(*) filter(
          where driver_incentive_raw is not null
          or driver_incentive_rpc_raw is not null
          or passenger_incentive_raw is not null
          or passenger_incentive_rpc_raw is not null
        ) as has_incentive,
        sum(passenger_seats) as passengers,
        round(sum(journey_distance)::numeric/1000,2) as distance,
        round(sum(journey_duration)::numeric/60,2) as duration
        FROM triplist a
        LEFT JOIN geo.perimeters b ON a.journey_start_insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        LEFT JOIN geo.perimeters c ON a.journey_end_insee=c.arr and c.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
        GROUP BY LEAST(b.country, c.country), GREATEST(b.country, c.country)
        HAVING (LEAST(b.country, c.country)) IS NOT NULL OR (GREATEST(b.country, c.country)) IS NOT NULL
      )
      SELECT a.year, a.month, a.type::observatory.monthly_flux_type_enum, a.territory_1, b.l_territory as l_territory_1, b.lng as lng_1, b.lat as lat_1, 
      a.territory_2, c.l_territory as l_territory_2,c.lng as lng_2, c.lat as lat_2, 
      a.journeys, a.has_incentive, a.passengers, a.distance, a.duration 
      FROM flux a
      LEFT JOIN perim b on concat(a.territory_1,a.type) = concat(b.territory,b.type) 
      LEFT JOIN perim c on concat(a.territory_2,a.type) = concat(c.territory,c.type)
      ORDER BY a.territory_1,a.territory_2
    );
  ';
  EXECUTE sql;
  INSERT INTO observatory.monthly_flux (
    year,
    month,
    type,
    territory_1,
    l_territory_1,
    lng_1,
    lat_1,
    territory_2,
    l_territory_2,
    lng_2,
    lat_2,
    journeys,
    has_incentive,
    passengers,
    distance,
    duration
  )
  SELECT * FROM temp_flux
  ON CONFLICT 
  ON CONSTRAINT monthly_flux_unique_key
  DO NOTHING;
  DROP TABLE temp_flux;
  END
  $_$;


--
-- Name: insert_monthly_occupation(integer, integer); Type: PROCEDURE; Schema: observatory; Owner: -
--

CREATE PROCEDURE observatory.insert_monthly_occupation(IN year integer, IN month integer)
    LANGUAGE plpgsql
    AS $_$
  DECLARE
  sql text;
  BEGIN
  sql := '
  CREATE TEMP TABLE temp_occupation as (
    WITH perim as (
      SELECT territory,
      l_territory,
      type,
      geom
      FROM geo.perimeters_centroid
      WHERE year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
      UNION
      SELECT territory,
      l_territory,
      ''com'' as type,
      geom
      FROM geo.perimeters_centroid
      WHERE year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
      AND type = ''country''
      AND territory <>''XXXXX''
    ),
    triplist as (
      SELECT 
      a.acquisition_id AS journey_id,
      a.trip_id,
      CASE WHEN a.start_geo_code ~ ''^97[1-2]'' THEN a.datetime::timestamptz AT TIME ZONE ''America/Guadeloupe''
        WHEN a.start_geo_code ~ ''^973'' THEN a.datetime::timestamptz AT TIME ZONE ''America/Guyana''
        WHEN a.start_geo_code ~ ''^974'' THEN a.datetime::timestamptz AT TIME ZONE ''Indian/Reunion''
        WHEN a.start_geo_code ~ ''^976'' THEN a.datetime::timestamptz AT TIME ZONE ''Indian/Mayotte''
        ELSE a.datetime::timestamptz AT TIME ZONE ''Europe/Paris'' 
      END AS journey_start_datetime,
      st_x(a.start_position::geometry)::numeric AS journey_start_lon,
      st_y(a.start_position::geometry)::numeric AS journey_start_lat,
      cts.arr AS journey_start_insee,
      CASE WHEN a.start_geo_code ~ ''^97[1-2]'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''America/Guadeloupe''
        WHEN a.start_geo_code ~ ''^973'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''America/Guyana''
        WHEN a.start_geo_code ~ ''^974'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''Indian/Reunion''
        WHEN a.start_geo_code ~ ''^976'' THEN (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''Indian/Mayotte''
        ELSE (a.datetime + ((a.duration || ''seconds''::text)::interval))::timestamptz AT TIME ZONE ''Europe/Paris'' 
      END AS journey_end_datetime,
      st_x(a.end_position::geometry)::numeric AS journey_end_lon,
      st_y(a.end_position::geometry)::numeric AS journey_end_lat,
      cte.arr AS journey_end_insee,
      CASE
        WHEN a.distance IS NOT NULL THEN a.distance
        ELSE (a.meta ->> ''calc_distance''::text)::integer
      END AS journey_distance,
      CASE
        WHEN a.duration IS NOT NULL THEN a.duration
        ELSE (a.meta ->> ''calc_duration''::text)::integer
      END AS journey_duration,
      b.name AS operator,
      a.operator_class,
      a.seats AS passenger_seats,
      f.incentive AS passenger_incentive_raw,
      d.incentive_raw AS passenger_incentive_rpc_raw,
      g.incentive AS driver_incentive_raw,
      e.incentive_raw AS driver_incentive_rpc_raw
    FROM carpool.carpools a
      JOIN operator.operators b ON b._id = a.operator_id
      LEFT JOIN carpool.carpools c ON c.acquisition_id = a.acquisition_id AND c.is_driver = true
      LEFT JOIN geo.perimeters cts ON cts.arr::text = a.start_geo_code::text AND cts.year = geo.get_latest_millesime_or(date_part(''year''::text, a.datetime)::smallint)
      LEFT JOIN geo.perimeters cte ON cte.arr::text = a.end_geo_code::text AND cte.year = geo.get_latest_millesime_or(date_part(''year''::text, a.datetime)::smallint),
      LATERAL ( WITH data AS (
                  SELECT pi.policy_id,
                      sum(pi.amount) AS amount
                    FROM policy.incentives pi
                    WHERE pi.carpool_id = a._id AND pi.status = ''validated''::policy.incentive_status_enum
                    GROUP BY pi.policy_id
                  ), incentive AS (
                  SELECT data.policy_id,
                      ROW(cc.siret, data.amount::integer, pp.unit::character varying, data.policy_id, pp.name, ''incentive''::character varying) AS value,
                      data.amount,
                          CASE
                              WHEN pp.unit = ''point''::policy.policy_unit_enum THEN false
                              ELSE true
                          END AS financial
                    FROM data
                      LEFT JOIN policy.policies pp ON pp._id = data.policy_id
                      LEFT JOIN territory.territories tt ON pp.territory_id = tt._id
                      LEFT JOIN company.companies cc ON cc._id = tt.company_id
                  )
          SELECT array_agg(incentive.value) AS incentive_raw,
              sum(incentive.amount) AS incentive_sum,
              sum(incentive.amount) FILTER (WHERE incentive.financial IS TRUE) AS incentive_financial_sum,
              array_agg(incentive.policy_id) AS policy_id
            FROM incentive) as d,
      LATERAL ( WITH data AS (
                  SELECT pi.policy_id,
                      sum(pi.amount) AS amount
                    FROM policy.incentives pi
                    WHERE pi.carpool_id = c._id AND pi.status = ''validated''::policy.incentive_status_enum
                    GROUP BY pi.policy_id
                  ), incentive AS (
                  SELECT data.policy_id,
                      ROW(cc.siret, data.amount::integer, pp.unit::character varying, data.policy_id, pp.name, ''incentive''::character varying) AS value,
                      data.amount,
                          CASE
                              WHEN pp.unit = ''point''::policy.policy_unit_enum THEN false
                              ELSE true
                          END AS financial
                    FROM data
                      LEFT JOIN policy.policies pp ON pp._id = data.policy_id
                      LEFT JOIN territory.territories tt ON pp.territory_id = tt._id
                      LEFT JOIN company.companies cc ON cc._id = tt.company_id
                  )
          SELECT array_agg(incentive.value) AS incentive_raw,
              sum(incentive.amount) AS incentive_sum,
              sum(incentive.amount) FILTER (WHERE incentive.financial IS TRUE) AS incentive_financial_sum,
              array_agg(incentive.policy_id) AS policy_id
            FROM incentive) as e,
      LATERAL ( SELECT array_agg(json_array_elements.value) AS incentive
            FROM json_array_elements(a.meta -> ''payments''::text) json_array_elements(value)) as f,
      LATERAL ( SELECT array_agg(json_array_elements.value) AS incentive
            FROM json_array_elements(c.meta -> ''payments''::text) json_array_elements(value)) as g
      WHERE a.is_driver = false
      AND a.status = ''ok''
      AND date_part(''year'', a.datetime::timestamptz AT TIME ZONE ''UTC'') = '|| $1 ||'
      AND date_part(''month'', a.datetime::timestamptz AT TIME ZONE ''UTC'') = '|| $2 ||'
    ),
    journeys as (
      SELECT 
      journey_id,
      trip_id,
      journey_start_insee as insee,
      ''origin'' as one_way,
      journey_distance,
      passenger_seats,
      CASE WHEN driver_incentive_raw is not null
        OR driver_incentive_rpc_raw is not null
        OR passenger_incentive_raw is not null
        OR passenger_incentive_rpc_raw is not null
      THEN true
      ELSE false END as has_incentive
      FROM triplist
      UNION ALL
      SELECT 
      journey_id,
      trip_id,
      journey_end_insee as insee,
      ''destination'' as one_way,
      journey_distance,
      passenger_seats,
      CASE WHEN driver_incentive_raw is not null
        OR driver_incentive_rpc_raw is not null
        OR passenger_incentive_raw is not null
        OR passenger_incentive_rpc_raw is not null
      THEN true
      ELSE false END as has_incentive
      FROM triplist
    ),
    distances as(
      SELECT 
      journey_id,
      trip_id,
      insee,
      (journey_distance * passenger_seats) as passengers_distance,
      CASE WHEN row_number() OVER (PARTITION BY(insee,trip_id) ORDER BY journey_distance desc) = 1 
      THEN journey_distance 
      ELSE 0 END as driver_distance,
      has_incentive
      from journeys
      ),
      sum_distances as (
      SELECT 
      ''com'' as type, 
      b.arr as territory,  
      count(distinct journey_id) as journeys,
      count(distinct trip_id) as trips,
      count(distinct journey_id) filter(where has_incentive = true) as has_incentive, 
      sum(passengers_distance) as passengers_distance,
      sum(driver_distance) as driver_distance
      FROM distances a
      LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint) and b.com is not null
      GROUP BY b.arr
      HAVING b.arr IS NOT NULL
      UNION
      SELECT ''epci'' as type, 
      b.epci as territory, 
      count(distinct journey_id) as journeys,
      count(distinct trip_id) as trips,
      count(distinct journey_id) filter(where has_incentive = true) as has_incentive, 
      sum(passengers_distance) as passengers_distance,
      sum(driver_distance) as driver_distance
      FROM distances a
      LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
      GROUP BY b.epci, b.l_epci
      HAVING b.epci IS NOT NULL
      UNION
      SELECT ''aom'' as type, 
      b.aom as territory, 
      count(distinct journey_id) as journeys,
      count(distinct trip_id) as trips,
      count(distinct journey_id) filter(where has_incentive = true) as has_incentive, 
      sum(passengers_distance) as passengers_distance,
      sum(driver_distance) as driver_distance
      FROM distances a
      LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
      GROUP BY b.aom, b.l_aom
      HAVING b.aom IS NOT NULL
      UNION
      SELECT ''dep'' as type, 
      b.dep as territory,
      count(distinct journey_id) as journeys,
      count(distinct trip_id) as trips,
      count(distinct journey_id) filter(where has_incentive = true) as has_incentive, 
      sum(passengers_distance) as passengers_distance,
      sum(driver_distance) as driver_distance
      FROM distances a
      LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
      GROUP BY b.dep, b.l_dep
      HAVING b.dep IS NOT NULL
      UNION
      SELECT ''reg'' as type,
      b.reg as territory, 
      count(distinct journey_id) as journeys,
      count(distinct trip_id) as trips,
      count(distinct journey_id) filter(where has_incentive = true) as has_incentive,  
      sum(passengers_distance) as passengers_distance,
      sum(driver_distance) as driver_distance
      FROM distances a
      LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
      GROUP BY b.reg, b.l_reg
      HAVING b.reg IS NOT NULL
      UNION
      SELECT ''country'' as type, 
      b.country as territory, 
      count(distinct journey_id) as journeys,
      count(distinct trip_id) as trips,
      count(distinct journey_id) filter(where has_incentive = true) as has_incentive, 
      sum(passengers_distance) as passengers_distance,
      sum(driver_distance) as driver_distance
      FROM distances a
      LEFT JOIN geo.perimeters b ON a.insee=b.arr and b.year = geo.get_latest_millesime_or('|| $1 ||'::smallint)
      GROUP BY b.country, b.l_country
      HAVING b.country IS NOT NULL
    )
    SELECT '|| $1 ||' as year,
      '|| $2 ||' as month,
      a.type::observatory.monthly_occupation_type_enum,
      a.territory,
      b.l_territory,
      a.journeys,
      a.trips,
      a.has_incentive,
      round((a.passengers_distance + a.driver_distance)::numeric / a.driver_distance::numeric,2) as occupation_rate,
      ST_AsGeoJSON(b.geom,6)::json as geom 
      from sum_distances a
      LEFT JOIN perim b on a.territory=b.territory and a.type=b.type
      WHERE a.driver_distance <> 0
    );
  ';
  EXECUTE sql;
  INSERT INTO observatory.monthly_occupation (
    year,
    month,
    type,
    territory,
    l_territory,
    journeys,
    trips,
    has_incentive,
    occupation_rate,
    geom
  )
  SELECT * FROM temp_occupation
  ON CONFLICT 
  ON CONSTRAINT monthly_occupation_unique_key
  DO NOTHING;
  DROP TABLE temp_occupation;
  END
$_$;


--
-- Name: get_ancestors(integer[]); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_ancestors(ids integer[]) RETURNS integer[]
    LANGUAGE sql STABLE
    AS $$
  WITH RECURSIVE ancestors AS (
    SELECT 
      t.parent_territory_id AS ancestor
    FROM territory.territory_relation AS t
    JOIN unnest(ids) AS input_id ON input_id = t.child_territory_id
    UNION ALL
    SELECT
      t.parent_territory_id AS ancestor
    FROM territory.territory_relation AS t
    JOIN ancestors AS l ON l.ancestor = t.child_territory_id
  ) SELECT array_agg(distinct ancestor) FROM ancestors;
$$;


--
-- Name: get_arr(integer, timestamp with time zone); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_arr(_id integer, _at timestamp with time zone) RETURNS TABLE(arr character varying)
    LANGUAGE sql STABLE
    AS $_$
  WITH version AS (
    SELECT tp.arr
    FROM territory.territory_perimeters tp
    WHERE tp.territory_id = $1
      AND tp.valid_from <= $2
      AND (tp.valid_to IS NULL OR $2 < tp.valid_to)
    ORDER BY tp.version DESC
    LIMIT 1
  )
  SELECT unnest(v.arr) FROM version v
  UNION ALL
  SELECT s.arr FROM territory.get_arr_by_selectors($1, geo.get_latest_millesime()) s
  WHERE NOT EXISTS (SELECT 1 FROM version)
$_$;


--
-- Name: get_arr_by_selectors(integer, smallint); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_arr_by_selectors(_id integer, _year smallint DEFAULT NULL::smallint) RETURNS TABLE(arr character varying)
    LANGUAGE sql STABLE
    AS $_$
  SELECT DISTINCT r.arr
  FROM (
    SELECT array_agg(selector_type) AS types, array_agg(selector_value) AS codes
    FROM territory.territory_group_selector
    WHERE territory_group_id = $1
  ) s
  CROSS JOIN (SELECT DISTINCT year FROM geo.perimeters WHERE $2 IS NULL OR year = $2) y
  CROSS JOIN LATERAL geo.get_arr_by_selectors(s.types, s.codes, y.year) r
$_$;


--
-- Name: get_arr_range(integer, timestamp with time zone, timestamp with time zone); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_arr_range(_id integer, _from timestamp with time zone, _to timestamp with time zone) RETURNS TABLE(arr character varying)
    LANGUAGE sql STABLE
    AS $_$
  WITH versions AS (
    SELECT tp.arr, tstzrange(tp.valid_from, tp.valid_to) AS validity
    FROM territory.territory_perimeters tp
    WHERE tp.territory_id = $1
      AND tstzrange(tp.valid_from, tp.valid_to) && tstzrange($2, $3)
  )
  SELECT unnest(v.arr) FROM versions v
  UNION
  SELECT s.arr FROM territory.get_arr_by_selectors($1) s
  WHERE NOT COALESCE((SELECT range_agg(validity) FROM versions) @> tstzrange($2, $3), false)
$_$;


--
-- Name: get_breadcrumb(integer, integer[]); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_breadcrumb(target_id integer, ancestors_ids integer[]) RETURNS territory.breadcrumb
    LANGUAGE sql STABLE
    AS $$
  WITH breadcrumb AS (
    SELECT
      target_id as _id,
      array_remove(array_agg(country.name), NULL) as country,
      array_remove(array_agg(countrygroup.name), NULL) as countrygroup,
      array_remove(array_agg(district.name), NULL) as district,
      array_remove(array_agg(megalopolis.name), NULL) as megalopolis,
      array_remove(array_agg(other.name), NULL) as other,
      array_remove(array_agg(region.name), NULL) as region,
      array_remove(array_agg(state.name), NULL) as state,
      array_remove(array_agg(town.name), NULL) as town,
      array_remove(array_agg(towngroup.name), NULL) as towngroup
    FROM unnest(ARRAY[target_id]) AS target_id
    LEFT JOIN unnest(ancestors_ids) AS a_id ON TRUE
    LEFT JOIN territory.territories as country on (a_id = country._id OR target_id = country._id) AND country.level = 'country'
    LEFT JOIN territory.territories as countrygroup on (a_id = countrygroup._id OR target_id = countrygroup._id) AND countrygroup.level = 'countrygroup'
    LEFT JOIN territory.territories as district on (a_id = district._id OR target_id = district._id) AND district.level = 'district'
    LEFT JOIN territory.territories as megalopolis on (a_id = megalopolis._id OR target_id = megalopolis._id) AND megalopolis.level = 'megalopolis'
    LEFT JOIN territory.territories as other on (a_id = other._id OR target_id = other._id) AND other.level = 'other'
    LEFT JOIN territory.territories as region on (a_id = region._id OR target_id = region._id) AND region.level = 'region'
    LEFT JOIN territory.territories as state on (a_id = state._id OR target_id = state._id) AND state.level = 'state'
    LEFT JOIN territory.territories as town on (a_id = town._id OR target_id = town._id) AND town.level = 'town'
    LEFT JOIN territory.territories as towngroup on (a_id = towngroup._id OR target_id = towngroup._id) AND towngroup.level = 'towngroup'
    GROUP BY target_id
  )
  SELECT
    row(
        bc.country[1],
        bc.countrygroup[1],
        bc.district[1],
        bc.megalopolis[1],
        bc.other[1],
        bc.region[1],
        bc.state[1],
        bc.town[1],
        bc.towngroup[1]
      )::territory.breadcrumb as breadcrumb
  FROM breadcrumb as bc
$$;


--
-- Name: get_codes(integer, integer[]); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_codes(target_id integer, descendants_ids integer[]) RETURNS territory.codes
    LANGUAGE sql STABLE
    AS $$
  WITH codes AS (
    SELECT
      target_id as territory_id,
      array_remove(array_agg(distinct tc.value) FILTER(where tc.type = 'insee'), null) AS insee,
      array_remove(array_agg(distinct tc.value) FILTER(where tc.type = 'postcode'), null) AS postcode,
      array_remove(array_agg(distinct tc.value) FILTER(where tc.type = 'codedep'), null) AS codedep
    FROM territory.territory_codes AS tc
    WHERE territory_id = ANY(descendants_ids || target_id)
    GROUP BY target_id
  )
  SELECT
    row(
      c.insee,
      c.postcode,
      c.codedep
    )::territory.codes as codes
  FROM codes as c
$$;


--
-- Name: get_com_by_territory_id(integer, smallint); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_com_by_territory_id(_id integer, year smallint) RETURNS TABLE(com character varying)
    LANGUAGE sql STABLE
    AS $_$
  SELECT DISTINCT r.arr
  FROM (
    SELECT array_agg(selector_type) AS types, array_agg(selector_value) AS codes
    FROM territory.territory_group_selector
    WHERE territory_group_id = $1
  ) s
  CROSS JOIN LATERAL geo.get_arr_by_selectors(s.types, s.codes, $2) r
$_$;


--
-- Name: get_data(integer[]); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_data(ids integer[]) RETURNS SETOF territory.view
    LANGUAGE sql STABLE
    AS $$
WITH RECURSIVE
  -- get _id as table filter existing on territory.territories
  input AS (
    SELECT
      t._id,
      t.active::boolean,
      t.activable::boolean,
      t.level::territory.territory_level_enum,
      territory.get_ancestors(ARRAY[t._id]) as ancestors,
      territory.get_descendants(ARRAY[t._id]) as descendants
    FROM UNNEST(ids::int[]) as unnest_id
    JOIN territory.territories AS t on t._id = unnest_id
  ),
  codes AS (
    SELECT
      i._id,
      territory.get_codes(i._id, i.descendants) as codes
    FROM input as i
  ),
  direct_relation AS (
    SELECT
      i._id,
      array_remove(array_agg(distinct c.child_territory_id), NULL) as children,
      array_remove(array_agg(distinct p.parent_territory_id), NULL) as parents
    FROM input as i
    LEFT JOIN territory.territory_relation as c on c.parent_territory_id = i._id
    LEFT JOIN territory.territory_relation as p on p.child_territory_id = i._id
    GROUP BY i._id
  )
  SELECT
    i._id,
    i.active,
    i.activable,
    i.level,
    dr.parents as parents,
    dr.children as children,
    i.ancestors,
    i.descendants,
    (c.codes).insee::varchar[],
    (c.codes).postcode::varchar[],
    (c.codes).codedep::varchar[],
    territory.get_breadcrumb(i._id, i.ancestors) as breadcrumb
  FROM input AS i
  LEFT JOIN codes as c on c._id = i._id
  LEFT JOIN direct_relation as dr on dr._id = i._id;
$$;


--
-- Name: get_descendants(integer[]); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_descendants(ids integer[]) RETURNS integer[]
    LANGUAGE sql STABLE
    AS $$
  WITH RECURSIVE descendants AS (
    SELECT 
      t.child_territory_id AS descendant
    FROM territory.territory_relation AS t
    JOIN unnest(ids) AS input_id ON input_id = t.parent_territory_id
    UNION ALL
    SELECT
      t.child_territory_id AS descendant
    FROM territory.territory_relation AS t
    JOIN descendants AS l ON l.descendant = t.parent_territory_id
  ) SELECT array_agg(distinct descendant) FROM descendants;
$$;


--
-- Name: get_relations(integer[]); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_relations(ids integer[]) RETURNS integer[]
    LANGUAGE sql STABLE
    AS $$
  WITH data AS (
    SELECT * FROM unnest(territory.get_descendants(ids)) as _id
    UNION
    SELECT * FROM unnest(territory.get_ancestors(ids)) as _id
  ) SELECT array_agg(distinct _id) from data;
$$;


--
-- Name: get_selector_by_territory_id(integer[]); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.get_selector_by_territory_id(_id integer[]) RETURNS TABLE(territory_id integer, selector json)
    LANGUAGE sql STABLE
    AS $_$
  WITH selector_raw AS (
    SELECT
      territory_group_id,
      selector_type,
      ARRAY_AGG(selector_value) as selector_value
    FROM territory.territory_group_selector
    WHERE territory_group_id = ANY($1)
    GROUP BY territory_group_id, selector_type
  )
  SELECT
    territory_group_id as territory_id,
    JSON_OBJECT_AGG(
      selector_type,
      selector_value
    ) as selector
  FROM selector_raw
  GROUP BY territory_group_id
$_$;


--
-- Name: sync_territory_search(); Type: FUNCTION; Schema: territory; Owner: -
--

CREATE FUNCTION territory.sync_territory_search() RETURNS trigger
    LANGUAGE plpgsql
    AS $_$
BEGIN
  IF TG_OP <> 'INSERT' THEN
    DELETE FROM geo.territory_search WHERE type = 'custom' AND code = OLD._id::text;
  END IF;
  IF TG_OP <> 'DELETE' AND NEW.deleted_at IS NULL AND NEW._id::text ~ '^[1-9][0-9]{0,8}$' THEN
    INSERT INTO geo.territory_search (type, code, label) VALUES ('custom', NEW._id::text, NEW.name);
  END IF;
  RETURN NULL;
END;
$_$;


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: labels; Type: TABLE; Schema: anomaly; Owner: -
--

CREATE TABLE anomaly.labels (
    _id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    carpool_id integer NOT NULL,
    label character varying NOT NULL,
    conflicting_carpool_id integer,
    conflicting_operator_journey_id character varying,
    overlap_duration_ratio real,
    operator_journey_id character varying
);


--
-- Name: labels__id_seq; Type: SEQUENCE; Schema: anomaly; Owner: -
--

CREATE SEQUENCE anomaly.labels__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: labels__id_seq; Type: SEQUENCE OWNED BY; Schema: anomaly; Owner: -
--

ALTER SEQUENCE anomaly.labels__id_seq OWNED BY anomaly.labels._id;


--
-- Name: applications; Type: TABLE; Schema: application; Owner: -
--

CREATE TABLE application.applications (
    _id integer NOT NULL,
    uuid character varying DEFAULT public.uuid_generate_v4(),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    name character varying NOT NULL,
    owner_id integer NOT NULL,
    owner_service character varying NOT NULL,
    permissions character varying[] DEFAULT ARRAY[]::character varying[]
);


--
-- Name: applications_new__id_seq; Type: SEQUENCE; Schema: application; Owner: -
--

CREATE SEQUENCE application.applications_new__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: applications_new__id_seq; Type: SEQUENCE OWNED BY; Schema: application; Owner: -
--

ALTER SEQUENCE application.applications_new__id_seq OWNED BY application.applications._id;


--
-- Name: user_scopes; Type: TABLE; Schema: auth; Owner: -
--

CREATE TABLE auth.user_scopes (
    _id integer NOT NULL,
    user_id integer NOT NULL,
    operator_id integer,
    territory_id integer,
    is_default boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    scope_type text GENERATED ALWAYS AS (
CASE
    WHEN (operator_id IS NOT NULL) THEN 'o'::text
    ELSE 't'::text
END) STORED,
    CONSTRAINT user_scopes_check CHECK ((num_nonnulls(operator_id, territory_id) = 1))
);


--
-- Name: user_scopes__id_seq; Type: SEQUENCE; Schema: auth; Owner: -
--

CREATE SEQUENCE auth.user_scopes__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: user_scopes__id_seq; Type: SEQUENCE OWNED BY; Schema: auth; Owner: -
--

ALTER SEQUENCE auth.user_scopes__id_seq OWNED BY auth.user_scopes._id;


--
-- Name: users; Type: TABLE; Schema: auth; Owner: -
--

CREATE TABLE auth.users (
    _id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    email character varying NOT NULL,
    firstname character varying,
    lastname character varying,
    role character varying NOT NULL,
    last_login_at timestamp with time zone DEFAULT now() NOT NULL,
    analytics_id uuid DEFAULT gen_random_uuid() NOT NULL,
    deletion_warned_at timestamp with time zone,
    login_siren character varying(9),
    login_siret character varying(14),
    CONSTRAINT users_login_siret_format CHECK (((login_siret)::text ~ '^[0-9]{14}$'::text))
);


--
-- Name: users__id_seq; Type: SEQUENCE; Schema: auth; Owner: -
--

CREATE SEQUENCE auth.users__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: users__id_seq; Type: SEQUENCE OWNED BY; Schema: auth; Owner: -
--

ALTER SEQUENCE auth.users__id_seq OWNED BY auth.users._id;


--
-- Name: carpools_legacy_id_seq; Type: SEQUENCE; Schema: carpool_v2; Owner: -
--

CREATE SEQUENCE carpool_v2.carpools_legacy_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: carpools; Type: TABLE; Schema: carpool_v2; Owner: -
--

CREATE TABLE carpool_v2.carpools (
    _id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    operator_id integer NOT NULL,
    operator_journey_id character varying NOT NULL,
    operator_trip_id character varying,
    operator_class character(1) NOT NULL,
    start_datetime timestamp with time zone NOT NULL,
    start_position public.geography NOT NULL,
    end_datetime timestamp with time zone NOT NULL,
    end_position public.geography NOT NULL,
    distance integer NOT NULL,
    licence_plate character varying(32),
    driver_identity_key character varying(64),
    driver_operator_user_id character varying(256),
    driver_phone character varying(32),
    driver_phone_trunc character varying(32),
    driver_travelpass_name character varying(32),
    driver_travelpass_user_id character varying(128),
    driver_revenue integer NOT NULL,
    passenger_identity_key character varying(64),
    passenger_operator_user_id character varying(256),
    passenger_phone character varying(32),
    passenger_phone_trunc character varying(32),
    passenger_travelpass_name character varying(32),
    passenger_travelpass_user_id character varying(128),
    passenger_over_18 boolean,
    passenger_seats smallint NOT NULL,
    passenger_contribution integer NOT NULL,
    passenger_payments jsonb,
    uuid uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    legacy_id bigint DEFAULT nextval('carpool_v2.carpools_legacy_id_seq'::regclass) NOT NULL
);


--
-- Name: carpools__id_seq; Type: SEQUENCE; Schema: carpool_v2; Owner: -
--

CREATE SEQUENCE carpool_v2.carpools__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: carpools__id_seq; Type: SEQUENCE OWNED BY; Schema: carpool_v2; Owner: -
--

ALTER SEQUENCE carpool_v2.carpools__id_seq OWNED BY carpool_v2.carpools._id;


--
-- Name: geo; Type: TABLE; Schema: carpool_v2; Owner: -
--

CREATE TABLE carpool_v2.geo (
    _id integer NOT NULL,
    carpool_id integer NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    start_geo_code character varying(5),
    end_geo_code character varying(5),
    errors jsonb
);


--
-- Name: geo__id_seq; Type: SEQUENCE; Schema: carpool_v2; Owner: -
--

CREATE SEQUENCE carpool_v2.geo__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: geo__id_seq; Type: SEQUENCE OWNED BY; Schema: carpool_v2; Owner: -
--

ALTER SEQUENCE carpool_v2.geo__id_seq OWNED BY carpool_v2.geo._id;


--
-- Name: operator_incentive_counterparts; Type: TABLE; Schema: carpool_v2; Owner: -
--

CREATE TABLE carpool_v2.operator_incentive_counterparts (
    _id integer NOT NULL,
    carpool_id integer NOT NULL,
    target_is_driver boolean NOT NULL,
    siret character varying(14) NOT NULL,
    amount integer NOT NULL
);


--
-- Name: operator_incentive_counterparts__id_seq; Type: SEQUENCE; Schema: carpool_v2; Owner: -
--

CREATE SEQUENCE carpool_v2.operator_incentive_counterparts__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: operator_incentive_counterparts__id_seq; Type: SEQUENCE OWNED BY; Schema: carpool_v2; Owner: -
--

ALTER SEQUENCE carpool_v2.operator_incentive_counterparts__id_seq OWNED BY carpool_v2.operator_incentive_counterparts._id;


--
-- Name: operator_incentives; Type: TABLE; Schema: carpool_v2; Owner: -
--

CREATE TABLE carpool_v2.operator_incentives (
    _id integer NOT NULL,
    carpool_id integer NOT NULL,
    idx smallint NOT NULL,
    siret character varying(14) NOT NULL,
    amount integer NOT NULL
);


--
-- Name: operator_incentives__id_seq; Type: SEQUENCE; Schema: carpool_v2; Owner: -
--

CREATE SEQUENCE carpool_v2.operator_incentives__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: operator_incentives__id_seq; Type: SEQUENCE OWNED BY; Schema: carpool_v2; Owner: -
--

ALTER SEQUENCE carpool_v2.operator_incentives__id_seq OWNED BY carpool_v2.operator_incentives._id;


--
-- Name: requests; Type: TABLE; Schema: carpool_v2; Owner: -
--

CREATE TABLE carpool_v2.requests (
    _id integer NOT NULL,
    carpool_id integer NOT NULL,
    operator_id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    operator_journey_id character varying NOT NULL,
    payload jsonb,
    api_version character varying NOT NULL,
    cancel_code character varying(32),
    cancel_message character varying(512)
);


--
-- Name: requests__id_seq; Type: SEQUENCE; Schema: carpool_v2; Owner: -
--

CREATE SEQUENCE carpool_v2.requests__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: requests__id_seq; Type: SEQUENCE OWNED BY; Schema: carpool_v2; Owner: -
--

ALTER SEQUENCE carpool_v2.requests__id_seq OWNED BY carpool_v2.requests._id;


--
-- Name: status; Type: TABLE; Schema: carpool_v2; Owner: -
--

CREATE TABLE carpool_v2.status (
    _id integer NOT NULL,
    carpool_id integer NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    acquisition_status carpool_v2.carpool_acquisition_status_enum DEFAULT 'received'::carpool_v2.carpool_acquisition_status_enum NOT NULL,
    fraud_status carpool_v2.carpool_fraud_status_enum DEFAULT 'pending'::carpool_v2.carpool_fraud_status_enum NOT NULL,
    anomaly_status carpool_v2.carpool_anomaly_status_enum DEFAULT 'pending'::carpool_v2.carpool_anomaly_status_enum NOT NULL
);


--
-- Name: status__id_seq; Type: SEQUENCE; Schema: carpool_v2; Owner: -
--

CREATE SEQUENCE carpool_v2.status__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: status__id_seq; Type: SEQUENCE OWNED BY; Schema: carpool_v2; Owner: -
--

ALTER SEQUENCE carpool_v2.status__id_seq OWNED BY carpool_v2.status._id;


--
-- Name: terms_violation_error_labels; Type: TABLE; Schema: carpool_v2; Owner: -
--

CREATE TABLE carpool_v2.terms_violation_error_labels (
    _id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    carpool_id integer NOT NULL,
    labels character varying[] NOT NULL
);


--
-- Name: terms_violation_error_labels__id_seq; Type: SEQUENCE; Schema: carpool_v2; Owner: -
--

CREATE SEQUENCE carpool_v2.terms_violation_error_labels__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: terms_violation_error_labels__id_seq; Type: SEQUENCE OWNED BY; Schema: carpool_v2; Owner: -
--

ALTER SEQUENCE carpool_v2.terms_violation_error_labels__id_seq OWNED BY carpool_v2.terms_violation_error_labels._id;


--
-- Name: cee_application_errors; Type: TABLE; Schema: cee; Owner: -
--

CREATE TABLE cee.cee_application_errors (
    _id uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    operator_id integer NOT NULL,
    journey_type cee.journey_type_enum NOT NULL,
    error_type cee.application_error_enum NOT NULL,
    last_name_trunc character varying(3),
    phone_trunc character varying(32),
    driving_license character varying(64),
    datetime character varying(64),
    operator_journey_id character varying(256),
    application_id uuid,
    identity_key character varying(64)
);


--
-- Name: cee_applications; Type: TABLE; Schema: cee; Owner: -
--

CREATE TABLE cee.cee_applications (
    _id uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    operator_id integer NOT NULL,
    journey_type cee.journey_type_enum NOT NULL,
    is_specific boolean DEFAULT false NOT NULL,
    last_name_trunc character varying(3) NOT NULL,
    phone_trunc character varying(32) NOT NULL,
    datetime timestamp without time zone NOT NULL,
    carpool_id integer,
    driving_license character varying(64),
    application_timestamp timestamp without time zone NOT NULL,
    identity_key character varying(64),
    operator_journey_id character varying(255),
    CONSTRAINT cee_driving_license_constraint CHECK (
CASE
    WHEN (is_specific = true) THEN (driving_license IS NULL)
    ELSE (driving_license IS NOT NULL)
END),
    CONSTRAINT cee_operator_id_operator_journey_id_check_constraint CHECK (
CASE
    WHEN ((journey_type = 'short'::cee.journey_type_enum) AND (is_specific = false)) THEN (operator_journey_id IS NOT NULL)
    ELSE (operator_journey_id IS NULL)
END)
);


--
-- Name: cee_deleted_applications; Type: TABLE; Schema: cee; Owner: -
--

CREATE TABLE cee.cee_deleted_applications (
    _id uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    operator_id integer NOT NULL,
    journey_type cee.journey_type_enum NOT NULL,
    is_specific boolean DEFAULT false NOT NULL,
    last_name_trunc character varying(3) NOT NULL,
    phone_trunc character varying(32) NOT NULL,
    datetime timestamp without time zone NOT NULL,
    carpool_id integer,
    driving_license character varying(64),
    application_timestamp timestamp without time zone NOT NULL,
    identity_key character varying(64),
    operator_journey_id character varying(255),
    deleted_at timestamp with time zone DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT cee_driving_license_constraint CHECK (
CASE
    WHEN (is_specific = true) THEN (driving_license IS NULL)
    ELSE (driving_license IS NOT NULL)
END),
    CONSTRAINT cee_operator_id_operator_journey_id_check_constraint CHECK (
CASE
    WHEN ((journey_type = 'short'::cee.journey_type_enum) AND (is_specific = false)) THEN (operator_journey_id IS NOT NULL)
    ELSE (operator_journey_id IS NULL)
END)
);


--
-- Name: labels; Type: TABLE; Schema: cee; Owner: -
--

CREATE TABLE cee.labels (
    _id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    cee_application_id uuid NOT NULL,
    label character varying NOT NULL
);


--
-- Name: labels__id_seq; Type: SEQUENCE; Schema: cee; Owner: -
--

CREATE SEQUENCE cee.labels__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: labels__id_seq; Type: SEQUENCE OWNED BY; Schema: cee; Owner: -
--

ALTER SEQUENCE cee.labels__id_seq OWNED BY cee.labels._id;


--
-- Name: access_log; Type: TABLE; Schema: certificate; Owner: -
--

CREATE TABLE certificate.access_log (
    _id integer NOT NULL,
    certificate_id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    ip inet,
    user_agent character varying,
    user_id character varying,
    content_type character varying
);


--
-- Name: access_log__id_seq; Type: SEQUENCE; Schema: certificate; Owner: -
--

CREATE SEQUENCE certificate.access_log__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: access_log__id_seq; Type: SEQUENCE OWNED BY; Schema: certificate; Owner: -
--

ALTER SEQUENCE certificate.access_log__id_seq OWNED BY certificate.access_log._id;


--
-- Name: certificates; Type: TABLE; Schema: certificate; Owner: -
--

CREATE TABLE certificate.certificates (
    _id integer NOT NULL,
    uuid uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    identity_uuid uuid NOT NULL,
    operator_id integer NOT NULL,
    start_at timestamp with time zone,
    end_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    meta jsonb DEFAULT '{}'::jsonb NOT NULL
);


--
-- Name: certificates__id_seq; Type: SEQUENCE; Schema: certificate; Owner: -
--

CREATE SEQUENCE certificate.certificates__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: certificates__id_seq; Type: SEQUENCE OWNED BY; Schema: certificate; Owner: -
--

ALTER SEQUENCE certificate.certificates__id_seq OWNED BY certificate.certificates._id;


--
-- Name: certificates_new__id_seq; Type: SEQUENCE; Schema: certificate; Owner: -
--

CREATE SEQUENCE certificate.certificates_new__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: certificates_new__id_seq; Type: SEQUENCE OWNED BY; Schema: certificate; Owner: -
--

ALTER SEQUENCE certificate.certificates_new__id_seq OWNED BY certificate.certificates._id;


--
-- Name: companies; Type: TABLE; Schema: company; Owner: -
--

CREATE TABLE company.companies (
    siret character varying(14) NOT NULL,
    siren character varying(9) NOT NULL,
    nic character varying(5) NOT NULL,
    legal_name character varying(256) NOT NULL,
    company_naf_code character varying(5) NOT NULL,
    establishment_naf_code character varying(5) NOT NULL,
    legal_nature_code character varying(10),
    legal_nature_label character varying(256),
    nonprofit_code character varying(10),
    intra_vat character varying(16),
    geo public.geography,
    address character varying,
    headquarter boolean NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    _id integer NOT NULL,
    address_street character varying(255),
    address_postcode character varying(5),
    address_cedex character varying(128),
    address_city character varying(255)
);


--
-- Name: companies__id_seq; Type: SEQUENCE; Schema: company; Owner: -
--

CREATE SEQUENCE company.companies__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: companies__id_seq; Type: SEQUENCE OWNED BY; Schema: company; Owner: -
--

ALTER SEQUENCE company.companies__id_seq OWNED BY company.companies._id;


--
-- Name: carpools_by_day; Type: TABLE; Schema: dashboard_stats; Owner: -
--

CREATE TABLE dashboard_stats.carpools_by_day (
    "from" integer,
    "to" integer,
    start_date date,
    operator_id integer,
    operator_name character varying,
    journeys bigint,
    incented_journeys bigint,
    incentive_amount bigint
);


--
-- Name: operators_by_day; Type: TABLE; Schema: dashboard_stats; Owner: -
--

CREATE TABLE dashboard_stats.operators_by_day (
    territory_id integer NOT NULL,
    start_date date NOT NULL,
    direction text NOT NULL,
    operator_id integer NOT NULL,
    operator_name character varying,
    journeys numeric,
    incented_journeys numeric,
    incentive_amount numeric
);


--
-- Name: operators_by_month; Type: TABLE; Schema: dashboard_stats; Owner: -
--

CREATE TABLE dashboard_stats.operators_by_month (
    year integer NOT NULL,
    month integer NOT NULL,
    territory_id integer NOT NULL,
    direction text NOT NULL,
    operator_id integer NOT NULL,
    operator_name character varying,
    journeys numeric,
    incented_journeys numeric,
    incentive_amount numeric
);


--
-- Name: incentives; Type: TABLE; Schema: policy; Owner: -
--

CREATE TABLE policy.incentives (
    _id integer NOT NULL,
    policy_id integer NOT NULL,
    status policy.incentive_status_enum NOT NULL,
    meta json,
    carpool_id integer,
    amount integer DEFAULT 0 NOT NULL,
    datetime timestamp with time zone NOT NULL,
    result integer DEFAULT 0 NOT NULL,
    state policy.incentive_state_enum DEFAULT 'regular'::policy.incentive_state_enum NOT NULL,
    operator_id integer,
    operator_journey_id character varying
);


--
-- Name: view_dashboard_carpools; Type: VIEW; Schema: dashboard_stats; Owner: -
--

CREATE VIEW dashboard_stats.view_dashboard_carpools AS
 SELECT a.uuid AS carpool_id,
    a.operator_id,
    d.policy_id,
    d.status AS policy_status,
    COALESCE(d.amount, 0) AS incentive_amount,
        CASE
            WHEN ((c.start_geo_code)::text ~ '^97[1-2]'::text) THEN (a.start_datetime AT TIME ZONE 'America/Guadeloupe'::text)
            WHEN ((c.start_geo_code)::text ~ '^973'::text) THEN (a.start_datetime AT TIME ZONE 'America/Guyana'::text)
            WHEN ((c.start_geo_code)::text ~ '^974'::text) THEN (a.start_datetime AT TIME ZONE 'Indian/Reunion'::text)
            WHEN ((c.start_geo_code)::text ~ '^976'::text) THEN (a.start_datetime AT TIME ZONE 'Indian/Mayotte'::text)
            ELSE (a.start_datetime AT TIME ZONE 'Europe/Paris'::text)
        END AS start_datetime
   FROM (((carpool_v2.carpools a
     LEFT JOIN carpool_v2.status b ON ((a._id = b.carpool_id)))
     LEFT JOIN carpool_v2.geo c ON ((a._id = c.carpool_id)))
     LEFT JOIN policy.incentives d ON (((a.operator_id = d.operator_id) AND ((a.operator_journey_id)::text = (d.operator_journey_id)::text))))
  WHERE ((date_part('year'::text, a.start_datetime) >= (2020)::double precision) AND (a.start_datetime < (now() - '2 days'::interval day)) AND (b.acquisition_status = 'processed'::carpool_v2.carpool_acquisition_status_enum) AND (b.fraud_status = 'passed'::carpool_v2.carpool_fraud_status_enum) AND (b.anomaly_status = 'passed'::carpool_v2.carpool_anomaly_status_enum) AND (d.policy_id IS NOT NULL));


--
-- Name: anomaly_labels; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.anomaly_labels AS
 SELECT _id,
    created_at,
    carpool_id,
    label,
    conflicting_carpool_id,
    conflicting_operator_journey_id,
    overlap_duration_ratio,
    operator_journey_id
   FROM anomaly.labels;


--
-- Name: carpool_v2_carpools; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.carpool_v2_carpools AS
 SELECT _id,
    created_at,
    updated_at,
    operator_id,
    operator_journey_id,
    operator_trip_id,
    operator_class,
    start_datetime,
    start_position,
    end_datetime,
    end_position,
    distance,
    driver_identity_key,
    driver_operator_user_id,
    driver_phone,
    driver_phone_trunc,
    driver_travelpass_name,
    driver_travelpass_user_id,
    driver_revenue,
    passenger_identity_key,
    passenger_operator_user_id,
    passenger_phone,
    passenger_phone_trunc,
    passenger_travelpass_name,
    passenger_travelpass_user_id,
    passenger_over_18,
    passenger_seats,
    passenger_contribution,
    passenger_payments,
    uuid,
    legacy_id
   FROM carpool_v2.carpools;


--
-- Name: carpool_v2_geo; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.carpool_v2_geo AS
 SELECT _id,
    carpool_id,
    updated_at,
    start_geo_code,
    end_geo_code,
    errors
   FROM carpool_v2.geo;


--
-- Name: carpool_v2_operator_incentives; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.carpool_v2_operator_incentives AS
 SELECT _id,
    carpool_id,
    idx,
    siret,
    amount
   FROM carpool_v2.operator_incentives;


--
-- Name: carpool_v2_status; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.carpool_v2_status AS
 SELECT _id,
    carpool_id,
    updated_at,
    (acquisition_status)::text AS acquisition_status,
    (fraud_status)::text AS fraud_status,
    (anomaly_status)::text AS anomaly_status
   FROM carpool_v2.status;


--
-- Name: carpool_v2_terms_violation_error_labels; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.carpool_v2_terms_violation_error_labels AS
 SELECT _id,
    created_at,
    carpool_id,
    labels
   FROM carpool_v2.terms_violation_error_labels;


--
-- Name: cee_cee_applications; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.cee_cee_applications AS
 SELECT _id,
    created_at,
    updated_at,
    operator_id,
    (journey_type)::text AS journey_type,
    is_specific,
    datetime,
    carpool_id,
    application_timestamp,
    operator_journey_id
   FROM cee.cee_applications;


--
-- Name: company_companies; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.company_companies AS
 SELECT _id,
    siret,
    siren,
    nic,
    legal_name,
    company_naf_code,
    establishment_naf_code,
    legal_nature_code,
    legal_nature_label,
    nonprofit_code,
    intra_vat,
    geo,
    address,
    headquarter,
    updated_at,
    address_street,
    address_postcode,
    address_cedex,
    address_city
   FROM company.companies;


--
-- Name: labels; Type: TABLE; Schema: fraudcheck; Owner: -
--

CREATE TABLE fraudcheck.labels (
    _id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    carpool_id integer NOT NULL,
    label character varying NOT NULL
);


--
-- Name: fraudcheck_labels; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.fraudcheck_labels AS
 SELECT _id,
    created_at,
    carpool_id,
    label
   FROM fraudcheck.labels;


--
-- Name: operators; Type: TABLE; Schema: operator; Owner: -
--

CREATE TABLE operator.operators (
    _id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    name character varying NOT NULL,
    legal_name character varying,
    siret character varying NOT NULL,
    cgu_accepted_at timestamp with time zone,
    cgu_accepted_by character varying,
    company json,
    address json,
    bank json,
    contacts json,
    uuid uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    support character varying(256)
);


--
-- Name: operator_operators; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.operator_operators AS
 SELECT _id,
    created_at,
    updated_at,
    deleted_at,
    name,
    legal_name,
    siret,
    cgu_accepted_at,
    cgu_accepted_by,
    company,
    address,
    bank,
    contacts,
    uuid,
    support
   FROM operator.operators;


--
-- Name: policy_incentives; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.policy_incentives AS
 SELECT _id,
    policy_id,
    (status)::text AS status,
    meta,
    carpool_id,
    amount,
    datetime,
    result,
    (state)::text AS state,
    operator_id,
    operator_journey_id
   FROM policy.incentives;


--
-- Name: policies; Type: TABLE; Schema: policy; Owner: -
--

CREATE TABLE policy.policies (
    _id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    territory_id integer,
    start_date timestamp with time zone,
    end_date timestamp with time zone,
    name character varying NOT NULL,
    description character varying,
    unit policy.policy_unit_enum,
    status policy.policy_status_enum NOT NULL,
    handler character varying(256),
    incentive_sum bigint DEFAULT 0 NOT NULL,
    max_amount bigint DEFAULT 0 NOT NULL,
    tz character varying(64) DEFAULT 'Europe/Paris'::character varying NOT NULL,
    descriptive_sheet_url character varying(512)
);


--
-- Name: policy_policies; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.policy_policies AS
 SELECT _id,
    created_at,
    updated_at,
    deleted_at,
    territory_id,
    start_date,
    end_date,
    name,
    description,
    (unit)::text AS unit,
    (status)::text AS status,
    handler,
    incentive_sum,
    max_amount,
    tz,
    descriptive_sheet_url
   FROM policy.policies;


--
-- Name: territory_group__id_seq; Type: SEQUENCE; Schema: territory; Owner: -
--

CREATE SEQUENCE territory.territory_group__id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: territory_group; Type: TABLE; Schema: territory; Owner: -
--

CREATE TABLE territory.territory_group (
    _id integer DEFAULT nextval('territory.territory_group__id_seq'::regclass) NOT NULL,
    company_id integer,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    name character varying(128) NOT NULL,
    shortname character varying DEFAULT ''::character varying,
    contacts json DEFAULT '{}'::json,
    address json DEFAULT '{}'::json
);


--
-- Name: territory_territory_group; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.territory_territory_group AS
 SELECT _id,
    company_id,
    created_at,
    updated_at,
    deleted_at,
    name,
    shortname,
    contacts,
    address
   FROM territory.territory_group;


--
-- Name: territory_group_selector; Type: TABLE; Schema: territory; Owner: -
--

CREATE TABLE territory.territory_group_selector (
    territory_group_id integer NOT NULL,
    selector_type character varying NOT NULL,
    selector_value character varying NOT NULL
);


--
-- Name: territory_territory_group_selector; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.territory_territory_group_selector AS
 SELECT territory_group_id,
    selector_type,
    selector_value
   FROM territory.territory_group_selector;


--
-- Name: territory_perimeters; Type: TABLE; Schema: territory; Owner: -
--

CREATE TABLE territory.territory_perimeters (
    _id integer NOT NULL,
    territory_id integer NOT NULL,
    version integer NOT NULL,
    arr character varying(5)[] NOT NULL,
    valid_from timestamp with time zone NOT NULL,
    valid_to timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT territory_perimeters_arr_check CHECK ((cardinality(arr) > 0)),
    CONSTRAINT territory_perimeters_check CHECK (((valid_to IS NULL) OR (valid_to > valid_from)))
);


--
-- Name: territory_territory_perimeters; Type: VIEW; Schema: dlk_export; Owner: -
--

CREATE VIEW dlk_export.territory_territory_perimeters AS
 SELECT _id,
    territory_id,
    version,
    arr,
    valid_from,
    valid_to,
    created_at
   FROM territory.territory_perimeters;


--
-- Name: exports; Type: TABLE; Schema: export; Owner: -
--

CREATE TABLE export.exports (
    _id integer NOT NULL,
    uuid uuid DEFAULT public.uuid_generate_v4() NOT NULL,
    target character varying(255) DEFAULT 'opendata'::character varying NOT NULL,
    status character varying(255) DEFAULT 'pending'::character varying NOT NULL,
    created_by integer NOT NULL,
    created_at timestamp without time zone DEFAULT now() NOT NULL,
    updated_at timestamp without time zone DEFAULT now() NOT NULL,
    params json NOT NULL,
    error json,
    filename character varying(255),
    file_size bigint
);


--
-- Name: exports__id_seq; Type: SEQUENCE; Schema: export; Owner: -
--

CREATE SEQUENCE export.exports__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: exports__id_seq; Type: SEQUENCE OWNED BY; Schema: export; Owner: -
--

ALTER SEQUENCE export.exports__id_seq OWNED BY export.exports._id;


--
-- Name: logs; Type: TABLE; Schema: export; Owner: -
--

CREATE TABLE export.logs (
    _id integer NOT NULL,
    export_id integer NOT NULL,
    created_at timestamp without time zone DEFAULT now() NOT NULL,
    type character varying(255) NOT NULL,
    message text NOT NULL
);


--
-- Name: logs__id_seq; Type: SEQUENCE; Schema: export; Owner: -
--

CREATE SEQUENCE export.logs__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: logs__id_seq; Type: SEQUENCE OWNED BY; Schema: export; Owner: -
--

ALTER SEQUENCE export.logs__id_seq OWNED BY export.logs._id;


--
-- Name: users_intraday_role_change_stats; Type: TABLE; Schema: fraud; Owner: -
--

CREATE TABLE fraud.users_intraday_role_change_stats (
    user_identity_key character varying(64),
    total_traveled_days bigint,
    total_consecutives_intraday_role_changes numeric,
    avg_daily_consecutives_intraday_role_changes numeric,
    max_daily_consecutives_intraday_role_changes bigint
);


--
-- Name: users_statistics; Type: TABLE; Schema: fraud; Owner: -
--

CREATE TABLE fraud.users_statistics (
    user_identity_key character varying(64),
    num_trips bigint,
    num_trips_as_driver bigint,
    num_trips_as_passenger bigint,
    num_journeys bigint,
    num_journeys_as_driver bigint,
    num_journeys_as_passenger bigint,
    datetime_first_trip timestamp with time zone,
    datetime_first_trip_as_driver timestamp with time zone,
    datetime_first_trip_as_passenger timestamp with time zone,
    datetime_last_trip timestamp with time zone,
    datetime_last_trip_as_driver timestamp with time zone,
    datetime_last_trip_as_passenger timestamp with time zone,
    average_journey_duration interval,
    average_journey_duration_as_driver interval,
    average_journey_duration_as_passenger interval,
    average_journey_distance numeric,
    average_journey_distance_as_driver numeric,
    average_journey_distance_as_passenger numeric,
    min_journey_distance integer,
    min_journey_distance_as_driver integer,
    min_journey_distance_as_passenger integer,
    max_journey_distance integer,
    max_journey_distance_as_driver integer,
    max_journey_distance_as_passenger integer,
    total_traveled_days bigint,
    total_traveled_days_as_driver bigint,
    total_traveled_days_as_passenger bigint,
    num_unique_operators bigint,
    num_unique_operators_as_driver bigint,
    num_unique_operators_as_passenger bigint,
    list_distinct_operators integer[],
    list_distinct_operators_as_driver integer[],
    list_distinct_operators_as_passenger integer[],
    average_passenger_seats numeric,
    average_passenger_seats_as_driver numeric,
    average_passenger_seats_as_passenger numeric,
    num_nightime_22_5_trips bigint,
    num_nightime_22_5_trips_as_driver bigint,
    num_nightime_22_5_trips_as_passenger bigint,
    average_speed numeric,
    average_speed_as_driver numeric,
    average_speed_as_passenger numeric,
    total_incentives_as_driver numeric,
    total_revenue_as_driver bigint,
    total_passengers_contribution_as_driver bigint,
    total_consecutives_intraday_role_changes numeric,
    avg_daily_consecutives_intraday_role_changes numeric,
    max_daily_consecutives_intraday_role_changes bigint,
    run_at timestamp with time zone
);


--
-- Name: labels__id_seq; Type: SEQUENCE; Schema: fraudcheck; Owner: -
--

CREATE SEQUENCE fraudcheck.labels__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: labels__id_seq; Type: SEQUENCE OWNED BY; Schema: fraudcheck; Owner: -
--

ALTER SEQUENCE fraudcheck.labels__id_seq OWNED BY fraudcheck.labels._id;


--
-- Name: phone_insights; Type: TABLE; Schema: fraudcheck; Owner: -
--

CREATE TABLE fraudcheck.phone_insights (
    id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    phone_trunc character varying(20),
    departure_date timestamp with time zone,
    end_date timestamp with time zone,
    num_days integer,
    average_duration double precision,
    average_distance double precision,
    total_incentives double precision,
    average_trip_count double precision,
    num_operators integer,
    driver_trip_percentage double precision,
    role_change boolean,
    intraday_change_count integer,
    total_change_count integer,
    intraday_change_percentage double precision,
    total_change_percentage double precision,
    carpool_days integer,
    carpool_day_list character varying[],
    trip_id_list character varying[],
    operator_list integer[]
);


--
-- Name: phone_insights_detailed; Type: TABLE; Schema: fraudcheck; Owner: -
--

CREATE TABLE fraudcheck.phone_insights_detailed (
    id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    phone_trunc character varying,
    operator_user_id character varying,
    departure_date timestamp with time zone,
    end_date timestamp with time zone,
    num_days integer,
    average_duration double precision,
    average_distance double precision,
    total_incentives double precision,
    average_trip_count double precision,
    num_operators integer,
    driver_trip_percentage double precision,
    role_change boolean,
    intraday_change_count integer,
    total_change_count integer,
    intraday_change_percentage double precision,
    total_change_percentage double precision,
    carpool_days integer,
    carpool_day_list text,
    trip_id_list text,
    operator_list text,
    average_seats double precision,
    night_time_count_21_6 integer,
    has_night_time_21_6 boolean,
    night_time_percentage_21_6 double precision,
    night_time_count_21_5 integer,
    has_night_time_21_5 boolean,
    night_time_percentage_21_5 double precision,
    night_time_count_22_5 integer,
    has_night_time_22_5 boolean,
    night_time_percentage_22_5 double precision,
    occupancy_rate_exceeded boolean,
    triangular_level_1 boolean,
    triangular_level_2 boolean,
    traveled_with_level_1 boolean,
    traveled_with_level_2 boolean,
    phone_trunc_changed double precision
);


--
-- Name: phone_insights_detailed_id_seq; Type: SEQUENCE; Schema: fraudcheck; Owner: -
--

CREATE SEQUENCE fraudcheck.phone_insights_detailed_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: phone_insights_detailed_id_seq; Type: SEQUENCE OWNED BY; Schema: fraudcheck; Owner: -
--

ALTER SEQUENCE fraudcheck.phone_insights_detailed_id_seq OWNED BY fraudcheck.phone_insights_detailed.id;


--
-- Name: phone_insights_detailed_old; Type: TABLE; Schema: fraudcheck; Owner: -
--

CREATE TABLE fraudcheck.phone_insights_detailed_old (
    id integer,
    created_at timestamp with time zone,
    phone_trunc character varying,
    operator_user_id character varying,
    departure_date timestamp with time zone,
    end_date timestamp with time zone,
    num_days integer,
    average_duration double precision,
    average_distance double precision,
    total_incentives double precision,
    average_trip_count double precision,
    num_operators integer,
    driver_trip_percentage double precision,
    role_change boolean,
    intraday_change_count integer,
    total_change_count integer,
    intraday_change_percentage double precision,
    total_change_percentage double precision,
    carpool_days integer,
    carpool_day_list text,
    trip_id_list text,
    operator_list text,
    average_seats double precision,
    night_time_count_21_6 integer,
    has_night_time_21_6 boolean,
    night_time_percentage_21_6 double precision,
    night_time_count_21_5 integer,
    has_night_time_21_5 boolean,
    night_time_percentage_21_5 double precision,
    night_time_count_22_5 integer,
    has_night_time_22_5 boolean,
    night_time_percentage_22_5 double precision,
    occupancy_rate_exceeded boolean,
    triangular_level_1 boolean,
    triangular_level_2 boolean,
    traveled_with_level_1 boolean,
    traveled_with_level_2 boolean,
    phone_trunc_changed double precision
);


--
-- Name: phone_insights_id_seq; Type: SEQUENCE; Schema: fraudcheck; Owner: -
--

CREATE SEQUENCE fraudcheck.phone_insights_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: phone_insights_id_seq; Type: SEQUENCE OWNED BY; Schema: fraudcheck; Owner: -
--

ALTER SEQUENCE fraudcheck.phone_insights_id_seq OWNED BY fraudcheck.phone_insights.id;


--
-- Name: potential_triangular_patterns; Type: TABLE; Schema: fraudcheck; Owner: -
--

CREATE TABLE fraudcheck.potential_triangular_patterns (
    id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    groupe integer,
    num_participants integer,
    num_trips integer,
    operator_list integer[],
    num_operators integer,
    average_duration double precision,
    departure_date timestamp without time zone,
    end_date timestamp without time zone,
    average_daily_trips double precision,
    total_change_percentage double precision[],
    total_incentives double precision,
    central_participants jsonb,
    intermediate_participants jsonb,
    journey_id_list character varying[],
    phone_trunc character varying[]
);


--
-- Name: potential_triangular_patterns_id_seq; Type: SEQUENCE; Schema: fraudcheck; Owner: -
--

CREATE SEQUENCE fraudcheck.potential_triangular_patterns_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: potential_triangular_patterns_id_seq; Type: SEQUENCE OWNED BY; Schema: fraudcheck; Owner: -
--

ALTER SEQUENCE fraudcheck.potential_triangular_patterns_id_seq OWNED BY fraudcheck.potential_triangular_patterns.id;


--
-- Name: triangular_patterns; Type: TABLE; Schema: fraudcheck; Owner: -
--

CREATE TABLE fraudcheck.triangular_patterns (
    id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    phone_trunc text,
    num_participants integer,
    num_trips integer,
    num_operators integer,
    average_duration double precision,
    departure_date timestamp with time zone,
    end_date timestamp with time zone,
    average_daily_trips double precision,
    level integer,
    operator_user_id character varying,
    num_days double precision,
    average_distance double precision,
    total_incentives double precision,
    average_trip_count double precision,
    driver_trip_percentage double precision,
    role_change boolean,
    intraday_change_count integer,
    total_change_count integer,
    intraday_change_percentage double precision,
    total_change_percentage double precision,
    carpool_days integer,
    carpool_day_list timestamp with time zone[],
    trip_id_list character varying[],
    average_seats double precision,
    night_time_count_21_6 integer,
    has_night_time_21_6 boolean,
    night_time_percentage_21_6 double precision,
    night_time_count_21_5 integer,
    has_night_time_21_5 boolean,
    night_time_percentage_21_5 double precision,
    night_time_count_22_5 integer,
    has_night_time_22_5 boolean,
    night_time_percentage_22_5 double precision,
    occupancy_rate_exceeded boolean,
    triangular_level_1 boolean,
    triangular_level_2 boolean,
    traveled_with_level_1 boolean,
    traveled_with_level_2 boolean,
    phone_trunc_changed double precision,
    operator_list integer[]
);


--
-- Name: triangular_patterns_id_seq; Type: SEQUENCE; Schema: fraudcheck; Owner: -
--

CREATE SEQUENCE fraudcheck.triangular_patterns_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: triangular_patterns_id_seq; Type: SEQUENCE OWNED BY; Schema: fraudcheck; Owner: -
--

ALTER SEQUENCE fraudcheck.triangular_patterns_id_seq OWNED BY fraudcheck.triangular_patterns.id;


--
-- Name: triangular_patterns_old; Type: TABLE; Schema: fraudcheck; Owner: -
--

CREATE TABLE fraudcheck.triangular_patterns_old (
    id integer,
    created_at timestamp with time zone,
    phone_trunc text,
    num_participants integer,
    num_trips double precision,
    num_operators integer,
    average_duration double precision,
    departure_date timestamp with time zone,
    end_date timestamp with time zone,
    average_daily_trips double precision,
    level integer,
    operator_user_id character varying,
    num_days double precision,
    average_distance double precision,
    total_incentives double precision,
    average_trip_count double precision,
    driver_trip_percentage double precision,
    role_change boolean,
    intraday_change_count integer,
    total_change_count integer,
    intraday_change_percentage double precision,
    total_change_percentage double precision,
    carpool_days integer,
    carpool_day_list timestamp with time zone[],
    trip_id_list character varying[],
    average_seats double precision,
    night_time_count_21_6 integer,
    has_night_time_21_6 boolean,
    night_time_percentage_21_6 double precision,
    night_time_count_21_5 integer,
    has_night_time_21_5 boolean,
    night_time_percentage_21_5 double precision,
    night_time_count_22_5 integer,
    has_night_time_22_5 boolean,
    night_time_percentage_22_5 double precision,
    occupancy_rate_exceeded boolean,
    triangular_level_1 boolean,
    triangular_level_2 boolean,
    traveled_with_level_1 boolean,
    traveled_with_level_2 boolean,
    phone_trunc_changed double precision,
    operator_list integer[]
);


--
-- Name: user_phone_change_history; Type: TABLE; Schema: fraudcheck; Owner: -
--

CREATE TABLE fraudcheck.user_phone_change_history (
    id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    total_changes integer,
    year_month date
);


--
-- Name: user_phone_change_history_id_seq; Type: SEQUENCE; Schema: fraudcheck; Owner: -
--

CREATE SEQUENCE fraudcheck.user_phone_change_history_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: user_phone_change_history_id_seq; Type: SEQUENCE OWNED BY; Schema: fraudcheck; Owner: -
--

ALTER SEQUENCE fraudcheck.user_phone_change_history_id_seq OWNED BY fraudcheck.user_phone_change_history.id;


--
-- Name: users_3_months_patterns; Type: TABLE; Schema: fraudcheck; Owner: -
--

CREATE TABLE fraudcheck.users_3_months_patterns (
    id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    phone_trunc character varying(20),
    total_incentives double precision,
    triangular boolean,
    has_night_time boolean,
    night_time_percentage double precision,
    occupancy_rate_exceeded boolean,
    average_seats double precision
);


--
-- Name: users_3_months_patterns_id_seq; Type: SEQUENCE; Schema: fraudcheck; Owner: -
--

CREATE SEQUENCE fraudcheck.users_3_months_patterns_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: users_3_months_patterns_id_seq; Type: SEQUENCE OWNED BY; Schema: fraudcheck; Owner: -
--

ALTER SEQUENCE fraudcheck.users_3_months_patterns_id_seq OWNED BY fraudcheck.users_3_months_patterns.id;


--
-- Name: com_evolution; Type: TABLE; Schema: geo; Owner: -
--

CREATE TABLE geo.com_evolution (
    year smallint NOT NULL,
    mod smallint NOT NULL,
    old_com character varying(5),
    new_com character varying(5),
    l_mod character varying
);


--
-- Name: dataset_migration; Type: TABLE; Schema: geo; Owner: -
--

CREATE TABLE geo.dataset_migration (
    key character varying(128) NOT NULL,
    datetime timestamp without time zone DEFAULT now() NOT NULL,
    millesime smallint DEFAULT (date_part('year'::text, now()))::smallint NOT NULL
);


--
-- Name: perimeters; Type: TABLE; Schema: geo; Owner: -
--

CREATE TABLE geo.perimeters (
    id integer NOT NULL,
    year smallint NOT NULL,
    centroid public.geometry(Point,4326) NOT NULL,
    geom public.geometry(MultiPolygon,4326) NOT NULL,
    geom_simple public.geometry(MultiPolygon,4326) NOT NULL,
    l_arr character varying(256),
    arr character varying(5),
    l_com character varying(256),
    com character varying(5),
    l_epci character varying(256),
    epci character varying(9),
    l_dep character varying(256),
    dep character varying(3),
    l_reg character varying(256),
    reg character varying(2),
    l_country character varying(256),
    country character varying(5),
    l_aom character varying(256),
    aom character varying(9),
    l_reseau character varying(256),
    reseau integer,
    pop integer,
    surface real
);


--
-- Name: perimeters_centroid; Type: TABLE; Schema: geo; Owner: -
--

CREATE TABLE geo.perimeters_centroid (
    id integer NOT NULL,
    year integer NOT NULL,
    territory character varying NOT NULL,
    l_territory character varying NOT NULL,
    type character varying NOT NULL,
    geom public.geometry(Point,4326) NOT NULL
);


--
-- Name: perimeters_centroid_id_seq; Type: SEQUENCE; Schema: geo; Owner: -
--

CREATE SEQUENCE geo.perimeters_centroid_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: perimeters_centroid_id_seq; Type: SEQUENCE OWNED BY; Schema: geo; Owner: -
--

ALTER SEQUENCE geo.perimeters_centroid_id_seq OWNED BY geo.perimeters_centroid.id;


--
-- Name: perimeters_id_seq; Type: SEQUENCE; Schema: geo; Owner: -
--

CREATE SEQUENCE geo.perimeters_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: perimeters_id_seq; Type: SEQUENCE OWNED BY; Schema: geo; Owner: -
--

ALTER SEQUENCE geo.perimeters_id_seq OWNED BY geo.perimeters.id;


--
-- Name: territory_search; Type: TABLE; Schema: geo; Owner: -
--

CREATE TABLE geo.territory_search (
    type text NOT NULL,
    code text NOT NULL,
    label text NOT NULL,
    label_folded text GENERATED ALWAYS AS (geo.fold_label(label)) STORED,
    words text GENERATED ALWAYS AS (btrim(regexp_replace(geo.fold_label(label), '[^[:alnum:]]+'::text, ' '::text, 'g'::text))) STORED,
    ts tsvector GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, geo.fold_label(label))) STORED,
    millesime smallint
);


--
-- Name: perimeters_aggregate; Type: TABLE; Schema: geo_stats; Owner: -
--

CREATE TABLE geo_stats.perimeters_aggregate (
    year smallint,
    type text,
    code character varying,
    libelle character varying(256),
    geom public.geometry
);


--
-- Name: view_evolution_com; Type: VIEW; Schema: geo_stats; Owner: -
--

CREATE VIEW geo_stats.view_evolution_com AS
 SELECT a.arr AS arr_2020,
    COALESCE(b.new_com, a.arr) AS arr_2021,
    COALESCE(c.new_com, a.arr) AS arr_2022,
    COALESCE(d.new_com, a.arr) AS arr_2023
   FROM (((geo.perimeters a
     LEFT JOIN geo.com_evolution b ON ((((a.arr)::text = (b.old_com)::text) AND (b.year = 2021))))
     LEFT JOIN geo.com_evolution c ON ((((a.arr)::text = (c.old_com)::text) AND (c.year = 2022))))
     LEFT JOIN geo.com_evolution d ON ((((a.arr)::text = (d.old_com)::text) AND (d.year = 2023))))
  WHERE (a.year = 2020)
  ORDER BY a.arr;


--
-- Name: tracking; Type: TABLE; Schema: honor; Owner: -
--

CREATE TABLE honor.tracking (
    _id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    type character varying(32) NOT NULL,
    employer character varying(255) DEFAULT ''::character varying NOT NULL
);


--
-- Name: tracking__id_seq; Type: SEQUENCE; Schema: honor; Owner: -
--

CREATE SEQUENCE honor.tracking__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: tracking__id_seq; Type: SEQUENCE OWNED BY; Schema: honor; Owner: -
--

ALTER SEQUENCE honor.tracking__id_seq OWNED BY honor.tracking._id;


--
-- Name: aires_covoiturage; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.aires_covoiturage (
    id integer NOT NULL,
    id_local character varying,
    nom_lieu character varying,
    ad_lieu character varying,
    com_lieu character varying,
    insee character varying,
    type character varying,
    date_maj date,
    ouvert boolean,
    source character varying,
    xlong character varying,
    ylat character varying,
    nbre_pl character varying,
    nbre_pmr character varying,
    duree character varying,
    horaires character varying,
    proprio character varying,
    lumiere character varying,
    comm character varying,
    geom public.geometry(Point,4326),
    created_at timestamp(0) without time zone DEFAULT now() NOT NULL
);


--
-- Name: aires_covoiturage_id_seq1; Type: SEQUENCE; Schema: observatoire_stats; Owner: -
--

CREATE SEQUENCE observatoire_stats.aires_covoiturage_id_seq1
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: aires_covoiturage_id_seq1; Type: SEQUENCE OWNED BY; Schema: observatoire_stats; Owner: -
--

ALTER SEQUENCE observatoire_stats.aires_covoiturage_id_seq1 OWNED BY observatoire_stats.aires_covoiturage.id;


--
-- Name: carpool_by_day; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.carpool_by_day (
    "from" character varying(5) NOT NULL,
    "to" character varying(5) NOT NULL,
    start_date date NOT NULL,
    journeys bigint,
    drivers bigint,
    passengers bigint,
    passenger_seats bigint,
    distance bigint,
    duration interval
);


--
-- Name: carpool_incentive_by_day; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.carpool_incentive_by_day (
    "from" character varying(5) NOT NULL,
    "to" character varying(5) NOT NULL,
    start_date date NOT NULL,
    collectivite bigint,
    operateur bigint,
    autres bigint
);


--
-- Name: carpool_newcomer_by_day; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.carpool_newcomer_by_day (
    "from" character varying(5) NOT NULL,
    "to" character varying(5) NOT NULL,
    start_date date NOT NULL,
    new_drivers bigint,
    new_passengers bigint
);


--
-- Name: dataset_migration; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.dataset_migration (
    key character varying(128) NOT NULL,
    millesime smallint DEFAULT (EXTRACT(year FROM now()))::smallint NOT NULL,
    datetime timestamp without time zone DEFAULT now() NOT NULL
);


--
-- Name: directions_by_day; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.directions_by_day (
    code character varying NOT NULL,
    type text NOT NULL,
    start_date date NOT NULL,
    direction text NOT NULL,
    journeys numeric,
    intra_journeys numeric,
    drivers numeric,
    passengers numeric,
    passenger_seats numeric,
    distance numeric
);


--
-- Name: directions_incentive_by_day; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.directions_incentive_by_day (
    code character varying NOT NULL,
    type text NOT NULL,
    start_date date NOT NULL,
    direction text NOT NULL,
    collectivite numeric,
    intra_collectivite numeric,
    operateur numeric,
    autres numeric
);


--
-- Name: directions_newcomer_by_day; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.directions_newcomer_by_day (
    code character varying NOT NULL,
    type text NOT NULL,
    start_date date NOT NULL,
    direction text NOT NULL,
    new_drivers numeric,
    new_passengers numeric
);


--
-- Name: distribution_by_month; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.distribution_by_month (
    year numeric NOT NULL,
    month numeric NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    hours json,
    distances json
);


--
-- Name: distribution_by_semester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.distribution_by_semester (
    year numeric NOT NULL,
    semester integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    hours json,
    distances json
);


--
-- Name: distribution_by_trimester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.distribution_by_trimester (
    year numeric NOT NULL,
    trimester integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    hours json,
    distances json
);


--
-- Name: distribution_by_year; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.distribution_by_year (
    year numeric NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    hours json,
    distances json
);


--
-- Name: distribution_distances_by_day; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.distribution_distances_by_day (
    code character varying NOT NULL,
    type text NOT NULL,
    start_date date NOT NULL,
    dist_classes text NOT NULL,
    direction text NOT NULL,
    journeys numeric,
    intra_journeys numeric
);


--
-- Name: distribution_hours_by_day; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.distribution_hours_by_day (
    code character varying NOT NULL,
    type text NOT NULL,
    start_date date NOT NULL,
    hour numeric NOT NULL,
    direction text NOT NULL,
    journeys numeric,
    intra_journeys numeric
);


--
-- Name: flux_by_month; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.flux_by_month (
    year integer,
    month integer,
    type text,
    territory_1 character varying,
    l_territory_1 character varying,
    territory_2 character varying,
    l_territory_2 character varying,
    journeys numeric,
    passengers numeric,
    distance numeric,
    duration numeric,
    lng_1 double precision,
    lat_1 double precision,
    lng_2 double precision,
    lat_2 double precision
);


--
-- Name: flux_by_semester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.flux_by_semester (
    year integer,
    semester integer,
    type text,
    territory_1 character varying,
    l_territory_1 character varying,
    territory_2 character varying,
    l_territory_2 character varying,
    journeys numeric,
    passengers numeric,
    distance numeric,
    duration numeric,
    lng_1 double precision,
    lat_1 double precision,
    lng_2 double precision,
    lat_2 double precision
);


--
-- Name: flux_by_trimester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.flux_by_trimester (
    year integer,
    trimester integer,
    type text,
    territory_1 character varying,
    l_territory_1 character varying,
    territory_2 character varying,
    l_territory_2 character varying,
    journeys numeric,
    passengers numeric,
    distance numeric,
    duration numeric,
    lng_1 double precision,
    lat_1 double precision,
    lng_2 double precision,
    lat_2 double precision
);


--
-- Name: flux_by_year; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.flux_by_year (
    year integer,
    type text,
    territory_1 character varying,
    l_territory_1 character varying,
    territory_2 character varying,
    l_territory_2 character varying,
    journeys numeric,
    passengers numeric,
    distance numeric,
    duration numeric,
    lng_1 double precision,
    lat_1 double precision,
    lng_2 double precision,
    lat_2 double precision
);


--
-- Name: incentive_by_month; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.incentive_by_month (
    year integer NOT NULL,
    month integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    collectivite numeric,
    operateur numeric,
    autres numeric
);


--
-- Name: incentive_by_semester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.incentive_by_semester (
    year integer NOT NULL,
    semester integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    collectivite numeric,
    operateur numeric,
    autres numeric
);


--
-- Name: incentive_by_trimester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.incentive_by_trimester (
    year integer NOT NULL,
    trimester integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    collectivite numeric,
    operateur numeric,
    autres numeric
);


--
-- Name: incentive_by_year; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.incentive_by_year (
    year integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    collectivite numeric,
    operateur numeric,
    autres numeric
);


--
-- Name: incentive_campaigns; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.incentive_campaigns (
    collectivite character varying,
    operateurs character varying,
    mise_a_jour date,
    email character varying,
    type character varying,
    code character varying,
    premiere_campagne character varying,
    budget_incitations integer,
    date_debut date,
    date_fin date,
    conducteur_montant_max_par_passager double precision,
    conducteur_montant_max_par_mois double precision,
    conducteur_montant_min_par_passager double precision,
    conducteur_trajets_max_par_mois integer,
    passager_trajets_max_par_mois integer,
    passager_gratuite character varying,
    passager_eligible_gratuite character varying,
    passager_reduction_ticket character varying,
    passager_eligibilite_reduction character varying,
    passager_montant_ticket character varying,
    zone_sens_des_trajets character varying,
    zone_exclusion character varying,
    si_zone_exclue_liste character varying,
    autre_exclusion character varying,
    trajet_longueur_min character varying,
    trajet_longueur_max character varying,
    trajet_classe_de_preuve character varying,
    autres_informations character varying,
    zone_sens_des_trajets_litteral character varying,
    lien_page_collectivite character varying,
    nom_plateforme character varying
);


--
-- Name: incentive_campaigns_old; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.incentive_campaigns_old (
    id integer NOT NULL,
    collectivite character varying,
    derniere_maj character varying,
    email character varying,
    type character varying,
    code character varying,
    premiere_campagne character varying,
    budget_incitations character varying,
    date_debut character varying,
    date_fin character varying,
    conducteur_montant_max_par_passager character varying,
    conducteur_montant_max_par_mois character varying,
    conducteur_montant_min_par_passager character varying,
    conducteur_trajets_max_par_mois character varying,
    passager_trajets_max_par_mois character varying,
    passager_gratuite character varying,
    passager_eligible_gratuite character varying,
    passager_reduction_ticket character varying,
    passager_eligibilite_reduction character varying,
    passager_montant_ticket character varying,
    zone_sens_des_trajets character varying,
    zone_exclusion character varying,
    si_zone_exclue_liste character varying,
    autre_exclusion character varying,
    trajet_longueur_min character varying,
    trajet_longueur_max character varying,
    trajet_classe_de_preuve character varying,
    operateurs character varying,
    autres_informations character varying,
    zone_sens_des_trajets_litteral character varying,
    lien character varying,
    nom_plateforme character varying
);


--
-- Name: incentive_campaigns_id_seq1; Type: SEQUENCE; Schema: observatoire_stats; Owner: -
--

CREATE SEQUENCE observatoire_stats.incentive_campaigns_id_seq1
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: incentive_campaigns_id_seq1; Type: SEQUENCE OWNED BY; Schema: observatoire_stats; Owner: -
--

ALTER SEQUENCE observatoire_stats.incentive_campaigns_id_seq1 OWNED BY observatoire_stats.incentive_campaigns_old.id;


--
-- Name: newcomer_by_month; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.newcomer_by_month (
    year integer NOT NULL,
    month integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    new_drivers numeric,
    new_passengers numeric
);


--
-- Name: newcomer_by_semester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.newcomer_by_semester (
    year integer NOT NULL,
    semester integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    new_drivers numeric,
    new_passengers numeric
);


--
-- Name: newcomer_by_trimester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.newcomer_by_trimester (
    year integer NOT NULL,
    trimester integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    new_drivers numeric,
    new_passengers numeric
);


--
-- Name: newcomer_by_year; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.newcomer_by_year (
    year integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    new_drivers numeric,
    new_passengers numeric
);


--
-- Name: occupation_by_month; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.occupation_by_month (
    year integer NOT NULL,
    month integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    journeys integer,
    occupation_rate double precision,
    geom json
);


--
-- Name: occupation_by_semester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.occupation_by_semester (
    year integer NOT NULL,
    semester integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    journeys integer,
    occupation_rate double precision,
    geom json
);


--
-- Name: occupation_by_trimester; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.occupation_by_trimester (
    year integer NOT NULL,
    trimester integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    journeys integer,
    occupation_rate double precision,
    geom json
);


--
-- Name: occupation_by_year; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.occupation_by_year (
    year integer NOT NULL,
    code character varying NOT NULL,
    libelle character varying,
    type text NOT NULL,
    direction text NOT NULL,
    journeys integer,
    occupation_rate double precision,
    geom json
);


--
-- Name: perimeters_aggregate; Type: TABLE; Schema: observatoire_stats; Owner: -
--

CREATE TABLE observatoire_stats.perimeters_aggregate (
    id integer NOT NULL,
    year integer NOT NULL,
    territory character varying NOT NULL,
    l_territory character varying NOT NULL,
    type character varying NOT NULL,
    geom public.geometry(MultiPolygon,4326) NOT NULL
);


--
-- Name: perimeters_aggregate_id_seq; Type: SEQUENCE; Schema: observatoire_stats; Owner: -
--

CREATE SEQUENCE observatoire_stats.perimeters_aggregate_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: perimeters_aggregate_id_seq; Type: SEQUENCE OWNED BY; Schema: observatoire_stats; Owner: -
--

ALTER SEQUENCE observatoire_stats.perimeters_aggregate_id_seq OWNED BY observatoire_stats.perimeters_aggregate.id;


--
-- Name: view_carpool; Type: VIEW; Schema: observatoire_stats; Owner: -
--

CREATE VIEW observatoire_stats.view_carpool AS
 SELECT a._id AS carpool_id,
    c.start_geo_code,
    c.end_geo_code,
    a.operator_id,
    a.distance,
    a.driver_revenue,
    a.passenger_seats,
    a.passenger_contribution,
    a.passenger_payments,
    b.acquisition_status,
    b.fraud_status,
    b.anomaly_status,
        CASE
            WHEN ((c.start_geo_code)::text ~ '^97[1-2]'::text) THEN (a.start_datetime AT TIME ZONE 'America/Guadeloupe'::text)
            WHEN ((c.start_geo_code)::text ~ '^973'::text) THEN (a.start_datetime AT TIME ZONE 'America/Guyana'::text)
            WHEN ((c.start_geo_code)::text ~ '^974'::text) THEN (a.start_datetime AT TIME ZONE 'Indian/Reunion'::text)
            WHEN ((c.start_geo_code)::text ~ '^976'::text) THEN (a.start_datetime AT TIME ZONE 'Indian/Mayotte'::text)
            ELSE (a.start_datetime AT TIME ZONE 'Europe/Paris'::text)
        END AS start_datetime,
        CASE
            WHEN ((c.end_geo_code)::text ~ '^97[1-2]'::text) THEN (a.end_datetime AT TIME ZONE 'America/Guadeloupe'::text)
            WHEN ((c.end_geo_code)::text ~ '^973'::text) THEN (a.end_datetime AT TIME ZONE 'America/Guyana'::text)
            WHEN ((c.end_geo_code)::text ~ '^974'::text) THEN (a.end_datetime AT TIME ZONE 'Indian/Reunion'::text)
            WHEN ((c.end_geo_code)::text ~ '^976'::text) THEN (a.end_datetime AT TIME ZONE 'Indian/Mayotte'::text)
            ELSE (a.end_datetime AT TIME ZONE 'Europe/Paris'::text)
        END AS end_datetime,
    (a.end_datetime - a.start_datetime) AS duration,
    COALESCE(a.driver_identity_key, a.driver_operator_user_id, a.driver_phone, a.driver_phone_trunc) AS driver_id,
    COALESCE(a.passenger_identity_key, a.passenger_operator_user_id, a.passenger_phone, a.passenger_phone_trunc) AS passenger_id
   FROM ((carpool_v2.carpools a
     LEFT JOIN carpool_v2.status b ON ((a._id = b.carpool_id)))
     LEFT JOIN carpool_v2.geo c ON ((a._id = c.carpool_id)))
  WHERE ((c.start_geo_code IS NOT NULL) AND (c.end_geo_code IS NOT NULL) AND (date_part('year'::text, a.start_datetime) >= (2020)::double precision) AND (a.start_datetime < (now() - '2 days'::interval day)));


--
-- Name: view_distribution; Type: VIEW; Schema: observatoire_stats; Owner: -
--

CREATE VIEW observatoire_stats.view_distribution AS
 SELECT COALESCE(b.new_com, a.start_geo_code) AS start,
    COALESCE(c.new_com, a.end_geo_code) AS "end",
    (a.start_datetime)::date AS start_date,
    EXTRACT(hour FROM a.start_datetime) AS hour,
        CASE
            WHEN (a.distance < 10000) THEN '0-10'::text
            WHEN ((a.distance >= 10000) AND (a.distance < 20000)) THEN '10-20'::text
            WHEN ((a.distance >= 20000) AND (a.distance < 30000)) THEN '20-30'::text
            WHEN ((a.distance >= 30000) AND (a.distance < 40000)) THEN '30-40'::text
            WHEN ((a.distance >= 40000) AND (a.distance < 50000)) THEN '40-50'::text
            ELSE '>50'::text
        END AS dist_classes
   FROM ((observatoire_stats.view_carpool a
     LEFT JOIN ( SELECT com_evolution.year,
            com_evolution.mod,
            com_evolution.old_com,
            com_evolution.new_com,
            com_evolution.l_mod
           FROM geo.com_evolution
          WHERE (com_evolution.year >= 2020)) b ON (((a.start_geo_code)::text = (b.old_com)::text)))
     LEFT JOIN ( SELECT com_evolution.year,
            com_evolution.mod,
            com_evolution.old_com,
            com_evolution.new_com,
            com_evolution.l_mod
           FROM geo.com_evolution
          WHERE (com_evolution.year >= 2020)) c ON (((a.end_geo_code)::text = (c.old_com)::text)))
  WHERE ((a.acquisition_status = 'processed'::carpool_v2.carpool_acquisition_status_enum) AND (a.fraud_status = 'passed'::carpool_v2.carpool_fraud_status_enum) AND (a.anomaly_status = 'passed'::carpool_v2.carpool_anomaly_status_enum));


--
-- Name: view_first_date_driver; Type: VIEW; Schema: observatoire_stats; Owner: -
--

CREATE VIEW observatoire_stats.view_first_date_driver AS
 SELECT DISTINCT ON (driver_id) driver_id,
    (min(start_datetime))::date AS first_date
   FROM observatoire_stats.view_carpool
  WHERE ((acquisition_status = 'processed'::carpool_v2.carpool_acquisition_status_enum) AND (fraud_status = 'passed'::carpool_v2.carpool_fraud_status_enum) AND (anomaly_status = 'passed'::carpool_v2.carpool_anomaly_status_enum))
  GROUP BY driver_id;


--
-- Name: view_first_date_passenger; Type: VIEW; Schema: observatoire_stats; Owner: -
--

CREATE VIEW observatoire_stats.view_first_date_passenger AS
 SELECT DISTINCT ON (passenger_id) passenger_id,
    (min(start_datetime))::date AS first_date
   FROM observatoire_stats.view_carpool
  WHERE ((acquisition_status = 'processed'::carpool_v2.carpool_acquisition_status_enum) AND (fraud_status = 'passed'::carpool_v2.carpool_fraud_status_enum) AND (anomaly_status = 'passed'::carpool_v2.carpool_anomaly_status_enum))
  GROUP BY passenger_id;


--
-- Name: view_location; Type: VIEW; Schema: observatoire_stats; Owner: -
--

CREATE VIEW observatoire_stats.view_location AS
 SELECT a._id AS carpool_id,
    COALESCE(d.new_com, c.start_geo_code) AS start_geo_code,
    COALESCE(e.new_com, c.end_geo_code) AS end_geo_code,
        CASE
            WHEN ((c.start_geo_code)::text ~ '^97[1-2]'::text) THEN (a.start_datetime AT TIME ZONE 'America/Guadeloupe'::text)
            WHEN ((c.start_geo_code)::text ~ '^973'::text) THEN (a.start_datetime AT TIME ZONE 'America/Guyana'::text)
            WHEN ((c.start_geo_code)::text ~ '^974'::text) THEN (a.start_datetime AT TIME ZONE 'Indian/Reunion'::text)
            WHEN ((c.start_geo_code)::text ~ '^976'::text) THEN (a.start_datetime AT TIME ZONE 'Indian/Mayotte'::text)
            ELSE (a.start_datetime AT TIME ZONE 'Europe/Paris'::text)
        END AS start_datetime,
    public.st_y((a.start_position)::public.geometry) AS start_lat,
    public.st_x((a.start_position)::public.geometry) AS start_lon,
    public.st_y((a.end_position)::public.geometry) AS end_lat,
    public.st_x((a.end_position)::public.geometry) AS end_lon
   FROM ((((carpool_v2.carpools a
     LEFT JOIN carpool_v2.status b ON ((a._id = b.carpool_id)))
     LEFT JOIN carpool_v2.geo c ON ((a._id = c.carpool_id)))
     LEFT JOIN ( SELECT com_evolution.year,
            com_evolution.mod,
            com_evolution.old_com,
            com_evolution.new_com,
            com_evolution.l_mod
           FROM geo.com_evolution
          WHERE (com_evolution.year >= 2020)) d ON (((c.start_geo_code)::text = (d.old_com)::text)))
     LEFT JOIN ( SELECT com_evolution.year,
            com_evolution.mod,
            com_evolution.old_com,
            com_evolution.new_com,
            com_evolution.l_mod
           FROM geo.com_evolution
          WHERE (com_evolution.year >= 2020)) e ON (((c.end_geo_code)::text = (e.old_com)::text)))
  WHERE ((date_part('year'::text, a.start_datetime) >= (2020)::double precision) AND (a.start_datetime < (now() - '2 days'::interval day)) AND (b.acquisition_status = 'processed'::carpool_v2.carpool_acquisition_status_enum) AND (b.fraud_status = 'passed'::carpool_v2.carpool_fraud_status_enum) AND (b.anomaly_status = 'passed'::carpool_v2.carpool_anomaly_status_enum));


--
-- Name: aires_covoiturage; Type: TABLE; Schema: observatory; Owner: -
--

CREATE TABLE observatory.aires_covoiturage (
    id integer NOT NULL,
    id_lieu character varying,
    nom_lieu character varying,
    ad_lieu character varying,
    com_lieu character varying,
    insee character varying,
    type character varying,
    date_maj date,
    ouvert boolean,
    source character varying,
    xlong character varying,
    ylat character varying,
    nbre_pl character varying,
    nbre_pmr character varying,
    duree character varying,
    horaires character varying,
    proprio character varying,
    lumiere character varying,
    comm character varying,
    geom public.geometry(Point,4326)
);


--
-- Name: aires_covoiturage_id_seq; Type: SEQUENCE; Schema: observatory; Owner: -
--

CREATE SEQUENCE observatory.aires_covoiturage_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: aires_covoiturage_id_seq; Type: SEQUENCE OWNED BY; Schema: observatory; Owner: -
--

ALTER SEQUENCE observatory.aires_covoiturage_id_seq OWNED BY observatory.aires_covoiturage.id;


--
-- Name: incentive_campaigns; Type: TABLE; Schema: observatory; Owner: -
--

CREATE TABLE observatory.incentive_campaigns (
    id integer NOT NULL,
    collectivite character varying,
    derniere_maj character varying,
    email character varying,
    type character varying,
    code character varying,
    premiere_campagne character varying,
    budget_incitations character varying,
    date_debut character varying,
    date_fin character varying,
    conducteur_montant_max_par_passager character varying,
    conducteur_montant_max_par_mois character varying,
    conducteur_montant_min_par_passager character varying,
    conducteur_trajets_max_par_mois character varying,
    passager_trajets_max_par_mois character varying,
    passager_gratuite character varying,
    passager_eligible_gratuite character varying,
    passager_reduction_ticket character varying,
    passager_eligibilite_reduction character varying,
    passager_montant_ticket character varying,
    zone_sens_des_trajets character varying,
    zone_exclusion character varying,
    si_zone_exclue_liste character varying,
    autre_exclusion character varying,
    trajet_longueur_min character varying,
    trajet_longueur_max character varying,
    trajet_classe_de_preuve character varying,
    operateurs character varying,
    autres_informations character varying,
    zone_sens_des_trajets_litteral character varying
);


--
-- Name: incentive_campaigns_id_seq; Type: SEQUENCE; Schema: observatory; Owner: -
--

CREATE SEQUENCE observatory.incentive_campaigns_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: incentive_campaigns_id_seq; Type: SEQUENCE OWNED BY; Schema: observatory; Owner: -
--

ALTER SEQUENCE observatory.incentive_campaigns_id_seq OWNED BY observatory.incentive_campaigns.id;


--
-- Name: monthly_distribution; Type: TABLE; Schema: observatory; Owner: -
--

CREATE TABLE observatory.monthly_distribution (
    id integer NOT NULL,
    year smallint NOT NULL,
    month smallint NOT NULL,
    territory character varying(9) NOT NULL,
    l_territory character varying NOT NULL,
    type observatory.monthly_distribution_type_enum NOT NULL,
    direction observatory.monthly_distribution_direction_enum NOT NULL,
    hours json NOT NULL,
    distances json NOT NULL
);


--
-- Name: monthly_distribution_id_seq; Type: SEQUENCE; Schema: observatory; Owner: -
--

CREATE SEQUENCE observatory.monthly_distribution_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: monthly_distribution_id_seq; Type: SEQUENCE OWNED BY; Schema: observatory; Owner: -
--

ALTER SEQUENCE observatory.monthly_distribution_id_seq OWNED BY observatory.monthly_distribution.id;


--
-- Name: monthly_flux; Type: TABLE; Schema: observatory; Owner: -
--

CREATE TABLE observatory.monthly_flux (
    id integer NOT NULL,
    year smallint NOT NULL,
    month smallint NOT NULL,
    type observatory.monthly_flux_type_enum NOT NULL,
    territory_1 character varying(9) NOT NULL,
    l_territory_1 character varying NOT NULL,
    lng_1 double precision NOT NULL,
    lat_1 double precision NOT NULL,
    territory_2 character varying(9) NOT NULL,
    l_territory_2 character varying NOT NULL,
    lng_2 double precision NOT NULL,
    lat_2 double precision NOT NULL,
    journeys integer NOT NULL,
    has_incentive integer NOT NULL,
    passengers integer NOT NULL,
    distance double precision NOT NULL,
    duration double precision NOT NULL
);


--
-- Name: monthly_flux_id_seq; Type: SEQUENCE; Schema: observatory; Owner: -
--

CREATE SEQUENCE observatory.monthly_flux_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: monthly_flux_id_seq; Type: SEQUENCE OWNED BY; Schema: observatory; Owner: -
--

ALTER SEQUENCE observatory.monthly_flux_id_seq OWNED BY observatory.monthly_flux.id;


--
-- Name: monthly_occupation; Type: TABLE; Schema: observatory; Owner: -
--

CREATE TABLE observatory.monthly_occupation (
    id integer NOT NULL,
    year smallint NOT NULL,
    month smallint NOT NULL,
    type observatory.monthly_occupation_type_enum NOT NULL,
    territory character varying(9) NOT NULL,
    l_territory character varying NOT NULL,
    journeys integer NOT NULL,
    trips integer NOT NULL,
    has_incentive integer NOT NULL,
    occupation_rate double precision NOT NULL,
    geom json NOT NULL
);


--
-- Name: monthly_occupation_id_seq; Type: SEQUENCE; Schema: observatory; Owner: -
--

CREATE SEQUENCE observatory.monthly_occupation_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: monthly_occupation_id_seq; Type: SEQUENCE OWNED BY; Schema: observatory; Owner: -
--

ALTER SEQUENCE observatory.monthly_occupation_id_seq OWNED BY observatory.monthly_occupation.id;


--
-- Name: perimeters_aggregate; Type: TABLE; Schema: observatory; Owner: -
--

CREATE TABLE observatory.perimeters_aggregate (
    id integer NOT NULL,
    year integer NOT NULL,
    territory character varying NOT NULL,
    l_territory character varying NOT NULL,
    type character varying NOT NULL,
    geom public.geometry(MultiPolygon,4326) NOT NULL
);


--
-- Name: perimeters_aggregate_id_seq; Type: SEQUENCE; Schema: observatory; Owner: -
--

CREATE SEQUENCE observatory.perimeters_aggregate_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: perimeters_aggregate_id_seq; Type: SEQUENCE OWNED BY; Schema: observatory; Owner: -
--

ALTER SEQUENCE observatory.perimeters_aggregate_id_seq OWNED BY observatory.perimeters_aggregate.id;


--
-- Name: operators__id_seq; Type: SEQUENCE; Schema: operator; Owner: -
--

CREATE SEQUENCE operator.operators__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: operators__id_seq; Type: SEQUENCE OWNED BY; Schema: operator; Owner: -
--

ALTER SEQUENCE operator.operators__id_seq OWNED BY operator.operators._id;


--
-- Name: thumbnails; Type: TABLE; Schema: operator; Owner: -
--

CREATE TABLE operator.thumbnails (
    _id integer NOT NULL,
    operator_id integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    data bytea NOT NULL
);


--
-- Name: thumbnails__id_seq; Type: SEQUENCE; Schema: operator; Owner: -
--

CREATE SEQUENCE operator.thumbnails__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: thumbnails__id_seq; Type: SEQUENCE OWNED BY; Schema: operator; Owner: -
--

ALTER SEQUENCE operator.thumbnails__id_seq OWNED BY operator.thumbnails._id;


--
-- Name: external; Type: TABLE; Schema: policy; Owner: -
--

CREATE TABLE policy.external (
    _id integer NOT NULL,
    territory_type character varying(10) NOT NULL,
    territory_code character varying(20) NOT NULL,
    territory_label character varying(256) NOT NULL,
    operator_ids integer[] NOT NULL,
    created_by_operator_id integer,
    created_by_territory_id integer,
    premiere_campagne boolean DEFAULT false NOT NULL,
    date_debut date NOT NULL,
    date_fin date,
    budget_incitations bigint,
    conducteur_montant_min_par_passager integer,
    conducteur_montant_max_par_passager integer,
    conducteur_montant_max_par_mois integer,
    conducteur_trajets_max_par_mois integer,
    passager_gratuite boolean DEFAULT false NOT NULL,
    passager_eligible_gratuite character varying(20),
    passager_reduction_ticket boolean DEFAULT false NOT NULL,
    passager_eligibilite_reduction character varying(20),
    passager_montant_ticket integer,
    passager_trajets_max_par_mois integer,
    zone_sens_des_trajets character varying(5),
    zone_exclusion boolean DEFAULT false NOT NULL,
    zone_exclusion_liste text,
    autre_exclusion text,
    trajet_distance_min integer,
    trajet_distance_max integer,
    trajet_classe_preuve character varying(1)[] NOT NULL,
    lien_page_collectivite character varying(500),
    autres_informations text,
    status character varying(10) DEFAULT 'draft'::character varying NOT NULL,
    validated_at timestamp with time zone,
    validated_by integer,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    uuid uuid DEFAULT gen_random_uuid() NOT NULL,
    rejection_reason text,
    rejected_at timestamp with time zone,
    rejected_by integer,
    published_at timestamp with time zone,
    published_by integer,
    created_by_user_id integer,
    updated_by_user_id integer,
    updated_by_operator_id integer,
    updated_by_territory_id integer,
    deleted_by_user_id integer,
    deleted_by_operator_id integer,
    deleted_by_territory_id integer,
    CONSTRAINT external_budget_incitations_check CHECK ((budget_incitations >= 0)),
    CONSTRAINT external_check CHECK (((date_fin IS NULL) OR (date_fin >= date_debut))),
    CONSTRAINT external_check1 CHECK (((created_by_operator_id IS NULL) OR (created_by_territory_id IS NULL))),
    CONSTRAINT external_conducteur_montant_max_par_mois_check CHECK ((conducteur_montant_max_par_mois >= 0)),
    CONSTRAINT external_conducteur_montant_max_par_passager_check CHECK ((conducteur_montant_max_par_passager >= 0)),
    CONSTRAINT external_conducteur_montant_min_par_passager_check CHECK ((conducteur_montant_min_par_passager >= 0)),
    CONSTRAINT external_conducteur_trajets_max_par_mois_check CHECK ((conducteur_trajets_max_par_mois >= 0)),
    CONSTRAINT external_deleted_by_scope_check CHECK (((deleted_by_operator_id IS NULL) OR (deleted_by_territory_id IS NULL))),
    CONSTRAINT external_operator_ids_check CHECK ((cardinality(operator_ids) > 0)),
    CONSTRAINT external_passager_eligibilite_reduction_check CHECK (((passager_eligibilite_reduction)::text = ANY (ARRAY[('tous'::character varying)::text, ('jeunes_18_25'::character varying)::text, ('demandeurs_emploi'::character varying)::text, ('mineurs'::character varying)::text, ('autre'::character varying)::text]))),
    CONSTRAINT external_passager_eligible_gratuite_check CHECK (((passager_eligible_gratuite)::text = ANY (ARRAY[('tous'::character varying)::text, ('jeunes_18_25'::character varying)::text, ('demandeurs_emploi'::character varying)::text, ('mineurs'::character varying)::text, ('autre'::character varying)::text]))),
    CONSTRAINT external_passager_montant_ticket_check CHECK ((passager_montant_ticket >= 0)),
    CONSTRAINT external_passager_trajets_max_par_mois_check CHECK ((passager_trajets_max_par_mois >= 0)),
    CONSTRAINT external_rejection_reason_check CHECK ((((status)::text = 'rejected'::text) = (rejection_reason IS NOT NULL))),
    CONSTRAINT external_status_check CHECK (((status)::text = ANY (ARRAY[('draft'::character varying)::text, ('validated'::character varying)::text, ('published'::character varying)::text, ('rejected'::character varying)::text]))),
    CONSTRAINT external_territory_type_check CHECK (((territory_type)::text = ANY (ARRAY[('com'::character varying)::text, ('epci'::character varying)::text, ('aom'::character varying)::text, ('dep'::character varying)::text, ('reg'::character varying)::text, ('country'::character varying)::text, ('custom'::character varying)::text]))),
    CONSTRAINT external_trajet_classe_preuve_check CHECK (((cardinality(trajet_classe_preuve) > 0) AND (trajet_classe_preuve <@ ARRAY['A'::character varying, 'B'::character varying, 'C'::character varying]))),
    CONSTRAINT external_trajet_distance_max_check CHECK ((trajet_distance_max >= 0)),
    CONSTRAINT external_trajet_distance_min_check CHECK ((trajet_distance_min >= 0)),
    CONSTRAINT external_updated_by_scope_check CHECK (((updated_by_operator_id IS NULL) OR (updated_by_territory_id IS NULL))),
    CONSTRAINT external_zone_sens_des_trajets_check CHECK (((zone_sens_des_trajets)::text = ANY (ARRAY[('ET'::character varying)::text, ('OU'::character varying)::text, ('ET/OU'::character varying)::text])))
);


--
-- Name: external__id_seq; Type: SEQUENCE; Schema: policy; Owner: -
--

CREATE SEQUENCE policy.external__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: external__id_seq; Type: SEQUENCE OWNED BY; Schema: policy; Owner: -
--

ALTER SEQUENCE policy.external__id_seq OWNED BY policy.external._id;


--
-- Name: incentives__id_seq; Type: SEQUENCE; Schema: policy; Owner: -
--

CREATE SEQUENCE policy.incentives__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: incentives__id_seq; Type: SEQUENCE OWNED BY; Schema: policy; Owner: -
--

ALTER SEQUENCE policy.incentives__id_seq OWNED BY policy.incentives._id;


--
-- Name: lock; Type: TABLE; Schema: policy; Owner: -
--

CREATE TABLE policy.lock (
    _id integer NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    stopped_at timestamp with time zone,
    success boolean,
    data json
);


--
-- Name: lock__id_seq; Type: SEQUENCE; Schema: policy; Owner: -
--

CREATE SEQUENCE policy.lock__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: lock__id_seq; Type: SEQUENCE OWNED BY; Schema: policy; Owner: -
--

ALTER SEQUENCE policy.lock__id_seq OWNED BY policy.lock._id;


--
-- Name: policies__id_seq; Type: SEQUENCE; Schema: policy; Owner: -
--

CREATE SEQUENCE policy.policies__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: policies__id_seq; Type: SEQUENCE OWNED BY; Schema: policy; Owner: -
--

ALTER SEQUENCE policy.policies__id_seq OWNED BY policy.policies._id;


--
-- Name: policy_metas; Type: TABLE; Schema: policy; Owner: -
--

CREATE TABLE policy.policy_metas (
    _id integer NOT NULL,
    policy_id integer NOT NULL,
    key character varying DEFAULT 'default'::character varying NOT NULL,
    value bigint,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    datetime timestamp without time zone
);


--
-- Name: policy_metas__id_seq; Type: SEQUENCE; Schema: policy; Owner: -
--

CREATE SEQUENCE policy.policy_metas__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: policy_metas__id_seq; Type: SEQUENCE OWNED BY; Schema: policy; Owner: -
--

ALTER SEQUENCE policy.policy_metas__id_seq OWNED BY policy.policy_metas._id;


--
-- Name: territory_perimeters__id_seq; Type: SEQUENCE; Schema: territory; Owner: -
--

CREATE SEQUENCE territory.territory_perimeters__id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: territory_perimeters__id_seq; Type: SEQUENCE OWNED BY; Schema: territory; Owner: -
--

ALTER SEQUENCE territory.territory_perimeters__id_seq OWNED BY territory.territory_perimeters._id;


--
-- Name: labels _id; Type: DEFAULT; Schema: anomaly; Owner: -
--

ALTER TABLE ONLY anomaly.labels ALTER COLUMN _id SET DEFAULT nextval('anomaly.labels__id_seq'::regclass);


--
-- Name: applications _id; Type: DEFAULT; Schema: application; Owner: -
--

ALTER TABLE ONLY application.applications ALTER COLUMN _id SET DEFAULT nextval('application.applications_new__id_seq'::regclass);


--
-- Name: user_scopes _id; Type: DEFAULT; Schema: auth; Owner: -
--

ALTER TABLE ONLY auth.user_scopes ALTER COLUMN _id SET DEFAULT nextval('auth.user_scopes__id_seq'::regclass);


--
-- Name: users _id; Type: DEFAULT; Schema: auth; Owner: -
--

ALTER TABLE ONLY auth.users ALTER COLUMN _id SET DEFAULT nextval('auth.users__id_seq'::regclass);


--
-- Name: carpools _id; Type: DEFAULT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.carpools ALTER COLUMN _id SET DEFAULT nextval('carpool_v2.carpools__id_seq'::regclass);


--
-- Name: geo _id; Type: DEFAULT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.geo ALTER COLUMN _id SET DEFAULT nextval('carpool_v2.geo__id_seq'::regclass);


--
-- Name: operator_incentive_counterparts _id; Type: DEFAULT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.operator_incentive_counterparts ALTER COLUMN _id SET DEFAULT nextval('carpool_v2.operator_incentive_counterparts__id_seq'::regclass);


--
-- Name: operator_incentives _id; Type: DEFAULT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.operator_incentives ALTER COLUMN _id SET DEFAULT nextval('carpool_v2.operator_incentives__id_seq'::regclass);


--
-- Name: requests _id; Type: DEFAULT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.requests ALTER COLUMN _id SET DEFAULT nextval('carpool_v2.requests__id_seq'::regclass);


--
-- Name: status _id; Type: DEFAULT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.status ALTER COLUMN _id SET DEFAULT nextval('carpool_v2.status__id_seq'::regclass);


--
-- Name: terms_violation_error_labels _id; Type: DEFAULT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.terms_violation_error_labels ALTER COLUMN _id SET DEFAULT nextval('carpool_v2.terms_violation_error_labels__id_seq'::regclass);


--
-- Name: labels _id; Type: DEFAULT; Schema: cee; Owner: -
--

ALTER TABLE ONLY cee.labels ALTER COLUMN _id SET DEFAULT nextval('cee.labels__id_seq'::regclass);


--
-- Name: access_log _id; Type: DEFAULT; Schema: certificate; Owner: -
--

ALTER TABLE ONLY certificate.access_log ALTER COLUMN _id SET DEFAULT nextval('certificate.access_log__id_seq'::regclass);


--
-- Name: certificates _id; Type: DEFAULT; Schema: certificate; Owner: -
--

ALTER TABLE ONLY certificate.certificates ALTER COLUMN _id SET DEFAULT nextval('certificate.certificates__id_seq'::regclass);


--
-- Name: companies _id; Type: DEFAULT; Schema: company; Owner: -
--

ALTER TABLE ONLY company.companies ALTER COLUMN _id SET DEFAULT nextval('company.companies__id_seq'::regclass);


--
-- Name: exports _id; Type: DEFAULT; Schema: export; Owner: -
--

ALTER TABLE ONLY export.exports ALTER COLUMN _id SET DEFAULT nextval('export.exports__id_seq'::regclass);


--
-- Name: logs _id; Type: DEFAULT; Schema: export; Owner: -
--

ALTER TABLE ONLY export.logs ALTER COLUMN _id SET DEFAULT nextval('export.logs__id_seq'::regclass);


--
-- Name: labels _id; Type: DEFAULT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.labels ALTER COLUMN _id SET DEFAULT nextval('fraudcheck.labels__id_seq'::regclass);


--
-- Name: phone_insights id; Type: DEFAULT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.phone_insights ALTER COLUMN id SET DEFAULT nextval('fraudcheck.phone_insights_id_seq'::regclass);


--
-- Name: phone_insights_detailed id; Type: DEFAULT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.phone_insights_detailed ALTER COLUMN id SET DEFAULT nextval('fraudcheck.phone_insights_detailed_id_seq'::regclass);


--
-- Name: potential_triangular_patterns id; Type: DEFAULT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.potential_triangular_patterns ALTER COLUMN id SET DEFAULT nextval('fraudcheck.potential_triangular_patterns_id_seq'::regclass);


--
-- Name: triangular_patterns id; Type: DEFAULT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.triangular_patterns ALTER COLUMN id SET DEFAULT nextval('fraudcheck.triangular_patterns_id_seq'::regclass);


--
-- Name: user_phone_change_history id; Type: DEFAULT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.user_phone_change_history ALTER COLUMN id SET DEFAULT nextval('fraudcheck.user_phone_change_history_id_seq'::regclass);


--
-- Name: users_3_months_patterns id; Type: DEFAULT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.users_3_months_patterns ALTER COLUMN id SET DEFAULT nextval('fraudcheck.users_3_months_patterns_id_seq'::regclass);


--
-- Name: perimeters id; Type: DEFAULT; Schema: geo; Owner: -
--

ALTER TABLE ONLY geo.perimeters ALTER COLUMN id SET DEFAULT nextval('geo.perimeters_id_seq'::regclass);


--
-- Name: perimeters_centroid id; Type: DEFAULT; Schema: geo; Owner: -
--

ALTER TABLE ONLY geo.perimeters_centroid ALTER COLUMN id SET DEFAULT nextval('geo.perimeters_centroid_id_seq'::regclass);


--
-- Name: tracking _id; Type: DEFAULT; Schema: honor; Owner: -
--

ALTER TABLE ONLY honor.tracking ALTER COLUMN _id SET DEFAULT nextval('honor.tracking__id_seq'::regclass);


--
-- Name: aires_covoiturage id; Type: DEFAULT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.aires_covoiturage ALTER COLUMN id SET DEFAULT nextval('observatoire_stats.aires_covoiturage_id_seq1'::regclass);


--
-- Name: incentive_campaigns_old id; Type: DEFAULT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.incentive_campaigns_old ALTER COLUMN id SET DEFAULT nextval('observatoire_stats.incentive_campaigns_id_seq1'::regclass);


--
-- Name: perimeters_aggregate id; Type: DEFAULT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.perimeters_aggregate ALTER COLUMN id SET DEFAULT nextval('observatoire_stats.perimeters_aggregate_id_seq'::regclass);


--
-- Name: aires_covoiturage id; Type: DEFAULT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.aires_covoiturage ALTER COLUMN id SET DEFAULT nextval('observatory.aires_covoiturage_id_seq'::regclass);


--
-- Name: incentive_campaigns id; Type: DEFAULT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.incentive_campaigns ALTER COLUMN id SET DEFAULT nextval('observatory.incentive_campaigns_id_seq'::regclass);


--
-- Name: monthly_distribution id; Type: DEFAULT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.monthly_distribution ALTER COLUMN id SET DEFAULT nextval('observatory.monthly_distribution_id_seq'::regclass);


--
-- Name: monthly_flux id; Type: DEFAULT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.monthly_flux ALTER COLUMN id SET DEFAULT nextval('observatory.monthly_flux_id_seq'::regclass);


--
-- Name: monthly_occupation id; Type: DEFAULT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.monthly_occupation ALTER COLUMN id SET DEFAULT nextval('observatory.monthly_occupation_id_seq'::regclass);


--
-- Name: perimeters_aggregate id; Type: DEFAULT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.perimeters_aggregate ALTER COLUMN id SET DEFAULT nextval('observatory.perimeters_aggregate_id_seq'::regclass);


--
-- Name: operators _id; Type: DEFAULT; Schema: operator; Owner: -
--

ALTER TABLE ONLY operator.operators ALTER COLUMN _id SET DEFAULT nextval('operator.operators__id_seq'::regclass);


--
-- Name: thumbnails _id; Type: DEFAULT; Schema: operator; Owner: -
--

ALTER TABLE ONLY operator.thumbnails ALTER COLUMN _id SET DEFAULT nextval('operator.thumbnails__id_seq'::regclass);


--
-- Name: external _id; Type: DEFAULT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external ALTER COLUMN _id SET DEFAULT nextval('policy.external__id_seq'::regclass);


--
-- Name: incentives _id; Type: DEFAULT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.incentives ALTER COLUMN _id SET DEFAULT nextval('policy.incentives__id_seq'::regclass);


--
-- Name: lock _id; Type: DEFAULT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.lock ALTER COLUMN _id SET DEFAULT nextval('policy.lock__id_seq'::regclass);


--
-- Name: policies _id; Type: DEFAULT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.policies ALTER COLUMN _id SET DEFAULT nextval('policy.policies__id_seq'::regclass);


--
-- Name: policy_metas _id; Type: DEFAULT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.policy_metas ALTER COLUMN _id SET DEFAULT nextval('policy.policy_metas__id_seq'::regclass);


--
-- Name: territory_perimeters _id; Type: DEFAULT; Schema: territory; Owner: -
--

ALTER TABLE ONLY territory.territory_perimeters ALTER COLUMN _id SET DEFAULT nextval('territory.territory_perimeters__id_seq'::regclass);


--
-- Name: labels labels_pkey; Type: CONSTRAINT; Schema: anomaly; Owner: -
--

ALTER TABLE ONLY anomaly.labels
    ADD CONSTRAINT labels_pkey PRIMARY KEY (_id);


--
-- Name: applications applications_new_pkey; Type: CONSTRAINT; Schema: application; Owner: -
--

ALTER TABLE ONLY application.applications
    ADD CONSTRAINT applications_new_pkey PRIMARY KEY (_id);


--
-- Name: user_scopes user_scopes_homogeneous_excl; Type: CONSTRAINT; Schema: auth; Owner: -
--

ALTER TABLE ONLY auth.user_scopes
    ADD CONSTRAINT user_scopes_homogeneous_excl EXCLUDE USING gist (user_id WITH =, scope_type WITH <>);


--
-- Name: user_scopes user_scopes_pkey; Type: CONSTRAINT; Schema: auth; Owner: -
--

ALTER TABLE ONLY auth.user_scopes
    ADD CONSTRAINT user_scopes_pkey PRIMARY KEY (_id);


--
-- Name: users users_pkey; Type: CONSTRAINT; Schema: auth; Owner: -
--

ALTER TABLE ONLY auth.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (_id);


--
-- Name: carpools carpools_pkey; Type: CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.carpools
    ADD CONSTRAINT carpools_pkey PRIMARY KEY (_id);


--
-- Name: geo geo_pkey; Type: CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.geo
    ADD CONSTRAINT geo_pkey PRIMARY KEY (_id);


--
-- Name: operator_incentive_counterparts operator_incentive_counterparts_pkey; Type: CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.operator_incentive_counterparts
    ADD CONSTRAINT operator_incentive_counterparts_pkey PRIMARY KEY (_id);


--
-- Name: operator_incentives operator_incentives_pkey; Type: CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.operator_incentives
    ADD CONSTRAINT operator_incentives_pkey PRIMARY KEY (_id);


--
-- Name: requests requests_pkey; Type: CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.requests
    ADD CONSTRAINT requests_pkey PRIMARY KEY (_id);


--
-- Name: status status_pkey; Type: CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.status
    ADD CONSTRAINT status_pkey PRIMARY KEY (_id);


--
-- Name: terms_violation_error_labels terms_violation_error_labels_pkey; Type: CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.terms_violation_error_labels
    ADD CONSTRAINT terms_violation_error_labels_pkey PRIMARY KEY (_id);


--
-- Name: cee_application_errors cee_application_errors_pkey; Type: CONSTRAINT; Schema: cee; Owner: -
--

ALTER TABLE ONLY cee.cee_application_errors
    ADD CONSTRAINT cee_application_errors_pkey PRIMARY KEY (_id);


--
-- Name: cee_applications cee_applications_pkey; Type: CONSTRAINT; Schema: cee; Owner: -
--

ALTER TABLE ONLY cee.cee_applications
    ADD CONSTRAINT cee_applications_pkey PRIMARY KEY (_id);


--
-- Name: cee_deleted_applications cee_deleted_applications_pkey; Type: CONSTRAINT; Schema: cee; Owner: -
--

ALTER TABLE ONLY cee.cee_deleted_applications
    ADD CONSTRAINT cee_deleted_applications_pkey PRIMARY KEY (_id);


--
-- Name: labels labels__id_key; Type: CONSTRAINT; Schema: cee; Owner: -
--

ALTER TABLE ONLY cee.labels
    ADD CONSTRAINT labels__id_key UNIQUE (_id);


--
-- Name: access_log access_log_pkey; Type: CONSTRAINT; Schema: certificate; Owner: -
--

ALTER TABLE ONLY certificate.access_log
    ADD CONSTRAINT access_log_pkey PRIMARY KEY (_id);


--
-- Name: certificates certificates_new_pkey; Type: CONSTRAINT; Schema: certificate; Owner: -
--

ALTER TABLE ONLY certificate.certificates
    ADD CONSTRAINT certificates_new_pkey PRIMARY KEY (_id);


--
-- Name: companies companies_pkey; Type: CONSTRAINT; Schema: company; Owner: -
--

ALTER TABLE ONLY company.companies
    ADD CONSTRAINT companies_pkey PRIMARY KEY (_id);


--
-- Name: operators_by_day operators_by_day_pkey; Type: CONSTRAINT; Schema: dashboard_stats; Owner: -
--

ALTER TABLE ONLY dashboard_stats.operators_by_day
    ADD CONSTRAINT operators_by_day_pkey PRIMARY KEY (territory_id, direction, start_date, operator_id);


--
-- Name: operators_by_month operators_by_month_pkey; Type: CONSTRAINT; Schema: dashboard_stats; Owner: -
--

ALTER TABLE ONLY dashboard_stats.operators_by_month
    ADD CONSTRAINT operators_by_month_pkey PRIMARY KEY (year, month, territory_id, direction, operator_id);


--
-- Name: exports exports_pkey; Type: CONSTRAINT; Schema: export; Owner: -
--

ALTER TABLE ONLY export.exports
    ADD CONSTRAINT exports_pkey PRIMARY KEY (_id);


--
-- Name: logs logs_pkey; Type: CONSTRAINT; Schema: export; Owner: -
--

ALTER TABLE ONLY export.logs
    ADD CONSTRAINT logs_pkey PRIMARY KEY (_id);


--
-- Name: labels labels_pkey; Type: CONSTRAINT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.labels
    ADD CONSTRAINT labels_pkey PRIMARY KEY (_id);


--
-- Name: phone_insights_detailed phone_insights_detailed_pkey; Type: CONSTRAINT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.phone_insights_detailed
    ADD CONSTRAINT phone_insights_detailed_pkey PRIMARY KEY (id);


--
-- Name: phone_insights phone_insights_pkey; Type: CONSTRAINT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.phone_insights
    ADD CONSTRAINT phone_insights_pkey PRIMARY KEY (id);


--
-- Name: potential_triangular_patterns potential_triangular_patterns_pkey; Type: CONSTRAINT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.potential_triangular_patterns
    ADD CONSTRAINT potential_triangular_patterns_pkey PRIMARY KEY (id);


--
-- Name: triangular_patterns triangular_patterns_pkey; Type: CONSTRAINT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.triangular_patterns
    ADD CONSTRAINT triangular_patterns_pkey PRIMARY KEY (id);


--
-- Name: user_phone_change_history user_phone_change_history_pkey; Type: CONSTRAINT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.user_phone_change_history
    ADD CONSTRAINT user_phone_change_history_pkey PRIMARY KEY (id);


--
-- Name: users_3_months_patterns users_3_months_patterns_pkey; Type: CONSTRAINT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.users_3_months_patterns
    ADD CONSTRAINT users_3_months_patterns_pkey PRIMARY KEY (id);


--
-- Name: dataset_migration dataset_migration_pkey; Type: CONSTRAINT; Schema: geo; Owner: -
--

ALTER TABLE ONLY geo.dataset_migration
    ADD CONSTRAINT dataset_migration_pkey PRIMARY KEY (key);


--
-- Name: perimeters_centroid perimeters_centroid_pkey; Type: CONSTRAINT; Schema: geo; Owner: -
--

ALTER TABLE ONLY geo.perimeters_centroid
    ADD CONSTRAINT perimeters_centroid_pkey PRIMARY KEY (id);


--
-- Name: perimeters_centroid perimeters_centroid_unique_key; Type: CONSTRAINT; Schema: geo; Owner: -
--

ALTER TABLE ONLY geo.perimeters_centroid
    ADD CONSTRAINT perimeters_centroid_unique_key UNIQUE (year, territory, type);


--
-- Name: perimeters perimeters_pkey; Type: CONSTRAINT; Schema: geo; Owner: -
--

ALTER TABLE ONLY geo.perimeters
    ADD CONSTRAINT perimeters_pkey PRIMARY KEY (id);


--
-- Name: territory_search territory_search_pkey; Type: CONSTRAINT; Schema: geo; Owner: -
--

ALTER TABLE ONLY geo.territory_search
    ADD CONSTRAINT territory_search_pkey PRIMARY KEY (type, code);


--
-- Name: tracking tracking_pkey; Type: CONSTRAINT; Schema: honor; Owner: -
--

ALTER TABLE ONLY honor.tracking
    ADD CONSTRAINT tracking_pkey PRIMARY KEY (_id);


--
-- Name: aires_covoiturage aires_covoiturage_pkey1; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.aires_covoiturage
    ADD CONSTRAINT aires_covoiturage_pkey1 PRIMARY KEY (id);


--
-- Name: carpool_by_day carpool_by_day_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.carpool_by_day
    ADD CONSTRAINT carpool_by_day_pkey PRIMARY KEY ("from", "to", start_date);


--
-- Name: carpool_incentive_by_day carpool_incentive_by_day_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.carpool_incentive_by_day
    ADD CONSTRAINT carpool_incentive_by_day_pkey PRIMARY KEY ("from", "to", start_date);


--
-- Name: carpool_newcomer_by_day carpool_newcomer_by_day_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.carpool_newcomer_by_day
    ADD CONSTRAINT carpool_newcomer_by_day_pkey PRIMARY KEY ("from", "to", start_date);


--
-- Name: dataset_migration dataset_migration_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.dataset_migration
    ADD CONSTRAINT dataset_migration_pkey PRIMARY KEY (key);


--
-- Name: directions_by_day directions_by_day_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.directions_by_day
    ADD CONSTRAINT directions_by_day_pkey PRIMARY KEY (code, type, direction, start_date);


--
-- Name: directions_incentive_by_day directions_incentive_by_day_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.directions_incentive_by_day
    ADD CONSTRAINT directions_incentive_by_day_pkey PRIMARY KEY (code, type, direction, start_date);


--
-- Name: directions_newcomer_by_day directions_newcomer_by_day_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.directions_newcomer_by_day
    ADD CONSTRAINT directions_newcomer_by_day_pkey PRIMARY KEY (code, type, direction, start_date);


--
-- Name: distribution_by_month distribution_by_month_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.distribution_by_month
    ADD CONSTRAINT distribution_by_month_pkey PRIMARY KEY (year, month, code, type, direction);


--
-- Name: distribution_by_semester distribution_by_semester_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.distribution_by_semester
    ADD CONSTRAINT distribution_by_semester_pkey PRIMARY KEY (year, semester, code, type, direction);


--
-- Name: distribution_by_trimester distribution_by_trimester_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.distribution_by_trimester
    ADD CONSTRAINT distribution_by_trimester_pkey PRIMARY KEY (year, trimester, code, type, direction);


--
-- Name: distribution_by_year distribution_by_year_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.distribution_by_year
    ADD CONSTRAINT distribution_by_year_pkey PRIMARY KEY (year, code, type, direction);


--
-- Name: distribution_distances_by_day distribution_distances_by_day_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.distribution_distances_by_day
    ADD CONSTRAINT distribution_distances_by_day_pkey PRIMARY KEY (code, type, direction, start_date, dist_classes);


--
-- Name: distribution_hours_by_day distribution_hours_by_day_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.distribution_hours_by_day
    ADD CONSTRAINT distribution_hours_by_day_pkey PRIMARY KEY (code, type, direction, start_date, hour);


--
-- Name: incentive_by_month incentive_by_month_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.incentive_by_month
    ADD CONSTRAINT incentive_by_month_pkey PRIMARY KEY (year, month, type, code, direction);


--
-- Name: incentive_by_semester incentive_by_semester_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.incentive_by_semester
    ADD CONSTRAINT incentive_by_semester_pkey PRIMARY KEY (year, semester, type, code, direction);


--
-- Name: incentive_by_trimester incentive_by_trimester_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.incentive_by_trimester
    ADD CONSTRAINT incentive_by_trimester_pkey PRIMARY KEY (year, trimester, type, code, direction);


--
-- Name: incentive_by_year incentive_by_year_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.incentive_by_year
    ADD CONSTRAINT incentive_by_year_pkey PRIMARY KEY (year, type, code, direction);


--
-- Name: incentive_campaigns_old incentive_campaigns_pkey1; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.incentive_campaigns_old
    ADD CONSTRAINT incentive_campaigns_pkey1 PRIMARY KEY (id);


--
-- Name: newcomer_by_month newcomer_by_month_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.newcomer_by_month
    ADD CONSTRAINT newcomer_by_month_pkey PRIMARY KEY (year, month, code, type, direction);


--
-- Name: newcomer_by_semester newcomer_by_semester_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.newcomer_by_semester
    ADD CONSTRAINT newcomer_by_semester_pkey PRIMARY KEY (year, semester, code, type, direction);


--
-- Name: newcomer_by_trimester newcomer_by_trimester_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.newcomer_by_trimester
    ADD CONSTRAINT newcomer_by_trimester_pkey PRIMARY KEY (year, trimester, code, type, direction);


--
-- Name: newcomer_by_year newcomer_by_year_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.newcomer_by_year
    ADD CONSTRAINT newcomer_by_year_pkey PRIMARY KEY (year, code, type, direction);


--
-- Name: occupation_by_month occupation_by_month_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.occupation_by_month
    ADD CONSTRAINT occupation_by_month_pkey PRIMARY KEY (year, month, code, type, direction);


--
-- Name: occupation_by_semester occupation_by_semester_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.occupation_by_semester
    ADD CONSTRAINT occupation_by_semester_pkey PRIMARY KEY (year, semester, code, type, direction);


--
-- Name: occupation_by_trimester occupation_by_trimester_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.occupation_by_trimester
    ADD CONSTRAINT occupation_by_trimester_pkey PRIMARY KEY (year, trimester, code, type, direction);


--
-- Name: occupation_by_year occupation_by_year_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.occupation_by_year
    ADD CONSTRAINT occupation_by_year_pkey PRIMARY KEY (year, code, type, direction);


--
-- Name: perimeters_aggregate perimeters_aggregate_pkey; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.perimeters_aggregate
    ADD CONSTRAINT perimeters_aggregate_pkey PRIMARY KEY (id);


--
-- Name: perimeters_aggregate perimeters_aggregate_unique_key; Type: CONSTRAINT; Schema: observatoire_stats; Owner: -
--

ALTER TABLE ONLY observatoire_stats.perimeters_aggregate
    ADD CONSTRAINT perimeters_aggregate_unique_key UNIQUE (year, territory, type);


--
-- Name: aires_covoiturage aires_covoiturage_id_lieu_key; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.aires_covoiturage
    ADD CONSTRAINT aires_covoiturage_id_lieu_key UNIQUE (id_lieu);


--
-- Name: aires_covoiturage aires_covoiturage_pkey; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.aires_covoiturage
    ADD CONSTRAINT aires_covoiturage_pkey PRIMARY KEY (id);


--
-- Name: incentive_campaigns incentive_campaigns_pkey; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.incentive_campaigns
    ADD CONSTRAINT incentive_campaigns_pkey PRIMARY KEY (id);


--
-- Name: monthly_distribution monthly_distribution_pkey; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.monthly_distribution
    ADD CONSTRAINT monthly_distribution_pkey PRIMARY KEY (id);


--
-- Name: monthly_distribution monthly_distribution_unique_key; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.monthly_distribution
    ADD CONSTRAINT monthly_distribution_unique_key UNIQUE (year, month, territory, type, direction);


--
-- Name: monthly_flux monthly_flux_pkey; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.monthly_flux
    ADD CONSTRAINT monthly_flux_pkey PRIMARY KEY (id);


--
-- Name: monthly_flux monthly_flux_unique_key; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.monthly_flux
    ADD CONSTRAINT monthly_flux_unique_key UNIQUE (year, month, type, territory_1, territory_2);


--
-- Name: monthly_occupation monthly_occupation_pkey; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.monthly_occupation
    ADD CONSTRAINT monthly_occupation_pkey PRIMARY KEY (id);


--
-- Name: monthly_occupation monthly_occupation_unique_key; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.monthly_occupation
    ADD CONSTRAINT monthly_occupation_unique_key UNIQUE (year, month, type, territory);


--
-- Name: perimeters_aggregate perimeters_aggregate_pkey; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.perimeters_aggregate
    ADD CONSTRAINT perimeters_aggregate_pkey PRIMARY KEY (id);


--
-- Name: perimeters_aggregate perimeters_aggregate_unique_key; Type: CONSTRAINT; Schema: observatory; Owner: -
--

ALTER TABLE ONLY observatory.perimeters_aggregate
    ADD CONSTRAINT perimeters_aggregate_unique_key UNIQUE (year, territory, type);


--
-- Name: operators operators_pkey; Type: CONSTRAINT; Schema: operator; Owner: -
--

ALTER TABLE ONLY operator.operators
    ADD CONSTRAINT operators_pkey PRIMARY KEY (_id);


--
-- Name: thumbnails thumbnails_pkey; Type: CONSTRAINT; Schema: operator; Owner: -
--

ALTER TABLE ONLY operator.thumbnails
    ADD CONSTRAINT thumbnails_pkey PRIMARY KEY (_id);


--
-- Name: external external_pkey; Type: CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_pkey PRIMARY KEY (_id);


--
-- Name: external external_uuid_key; Type: CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_uuid_key UNIQUE (uuid);


--
-- Name: incentives incentives_pkey; Type: CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.incentives
    ADD CONSTRAINT incentives_pkey PRIMARY KEY (_id);


--
-- Name: lock lock_pkey; Type: CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.lock
    ADD CONSTRAINT lock_pkey PRIMARY KEY (_id);


--
-- Name: policies policies_pkey; Type: CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.policies
    ADD CONSTRAINT policies_pkey PRIMARY KEY (_id);


--
-- Name: policy_metas policy_metas_pkey; Type: CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.policy_metas
    ADD CONSTRAINT policy_metas_pkey PRIMARY KEY (_id);


--
-- Name: territory_group territory_group_pkey; Type: CONSTRAINT; Schema: territory; Owner: -
--

ALTER TABLE ONLY territory.territory_group
    ADD CONSTRAINT territory_group_pkey PRIMARY KEY (_id);


--
-- Name: territory_perimeters territory_perimeters_pkey; Type: CONSTRAINT; Schema: territory; Owner: -
--

ALTER TABLE ONLY territory.territory_perimeters
    ADD CONSTRAINT territory_perimeters_pkey PRIMARY KEY (_id);


--
-- Name: territory_perimeters territory_perimeters_territory_id_version_key; Type: CONSTRAINT; Schema: territory; Owner: -
--

ALTER TABLE ONLY territory.territory_perimeters
    ADD CONSTRAINT territory_perimeters_territory_id_version_key UNIQUE (territory_id, version);


--
-- Name: labels_carpool_id_label_idx; Type: INDEX; Schema: anomaly; Owner: -
--

CREATE UNIQUE INDEX labels_carpool_id_label_idx ON anomaly.labels USING btree (carpool_id, label);


--
-- Name: applications_owner_service_owner_id_idx; Type: INDEX; Schema: application; Owner: -
--

CREATE INDEX applications_owner_service_owner_id_idx ON application.applications USING btree (owner_service, owner_id);


--
-- Name: applications_uuid_idx; Type: INDEX; Schema: application; Owner: -
--

CREATE UNIQUE INDEX applications_uuid_idx ON application.applications USING btree (uuid);


--
-- Name: user_scopes_one_default_key; Type: INDEX; Schema: auth; Owner: -
--

CREATE UNIQUE INDEX user_scopes_one_default_key ON auth.user_scopes USING btree (user_id) WHERE is_default;


--
-- Name: user_scopes_operator_idx; Type: INDEX; Schema: auth; Owner: -
--

CREATE INDEX user_scopes_operator_idx ON auth.user_scopes USING btree (operator_id) WHERE (operator_id IS NOT NULL);


--
-- Name: user_scopes_single_operator_key; Type: INDEX; Schema: auth; Owner: -
--

CREATE UNIQUE INDEX user_scopes_single_operator_key ON auth.user_scopes USING btree (user_id) WHERE (operator_id IS NOT NULL);


--
-- Name: user_scopes_territory_idx; Type: INDEX; Schema: auth; Owner: -
--

CREATE INDEX user_scopes_territory_idx ON auth.user_scopes USING btree (territory_id) WHERE (territory_id IS NOT NULL);


--
-- Name: user_scopes_territory_key; Type: INDEX; Schema: auth; Owner: -
--

CREATE UNIQUE INDEX user_scopes_territory_key ON auth.user_scopes USING btree (user_id, territory_id) WHERE (territory_id IS NOT NULL);


--
-- Name: users_email_idx; Type: INDEX; Schema: auth; Owner: -
--

CREATE UNIQUE INDEX users_email_idx ON auth.users USING btree (email);


--
-- Name: carpool_created_at_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_created_at_idx ON carpool_v2.carpools USING btree (created_at);


--
-- Name: carpool_driver_identity_key_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_driver_identity_key_idx ON carpool_v2.carpools USING btree (driver_identity_key);


--
-- Name: carpool_driver_operator_user_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_driver_operator_user_id_idx ON carpool_v2.carpools USING btree (driver_operator_user_id);


--
-- Name: carpool_driver_phone_trunc_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_driver_phone_trunc_idx ON carpool_v2.carpools USING btree (driver_phone_trunc);


--
-- Name: carpool_geo_carpool_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE UNIQUE INDEX carpool_geo_carpool_id_idx ON carpool_v2.geo USING btree (carpool_id);


--
-- Name: carpool_geo_end_geo_code; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_geo_end_geo_code ON carpool_v2.geo USING btree (end_geo_code);


--
-- Name: carpool_geo_start_geo_code; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_geo_start_geo_code ON carpool_v2.geo USING btree (start_geo_code);


--
-- Name: carpool_incentives_carpool_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE UNIQUE INDEX carpool_incentives_carpool_id_idx ON carpool_v2.operator_incentives USING btree (carpool_id, idx);


--
-- Name: carpool_incentives_siret_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_incentives_siret_idx ON carpool_v2.operator_incentives USING btree (siret);


--
-- Name: carpool_legacy_id; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_legacy_id ON carpool_v2.carpools USING btree (legacy_id) WITH (deduplicate_items='true');


--
-- Name: carpool_operator_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_operator_id_idx ON carpool_v2.carpools USING btree (operator_id);


--
-- Name: carpool_operator_journey_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_operator_journey_id_idx ON carpool_v2.carpools USING btree (operator_journey_id);


--
-- Name: carpool_operator_operator_journey_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE UNIQUE INDEX carpool_operator_operator_journey_id_idx ON carpool_v2.carpools USING btree (operator_id, operator_journey_id);


--
-- Name: carpool_passenger_identity_key_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_passenger_identity_key_idx ON carpool_v2.carpools USING btree (passenger_identity_key);


--
-- Name: carpool_passenger_operator_user_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_passenger_operator_user_id_idx ON carpool_v2.carpools USING btree (passenger_operator_user_id);


--
-- Name: carpool_passenger_phone_trunc_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_passenger_phone_trunc_idx ON carpool_v2.carpools USING btree (passenger_phone_trunc);


--
-- Name: carpool_requests_carpool_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_requests_carpool_id_idx ON carpool_v2.requests USING btree (carpool_id);


--
-- Name: carpool_start_datetime_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_start_datetime_idx ON carpool_v2.carpools USING btree (start_datetime);


--
-- Name: carpool_status_acquisition_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_status_acquisition_idx ON carpool_v2.status USING btree (acquisition_status);


--
-- Name: carpool_status_anomaly_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_status_anomaly_idx ON carpool_v2.status USING btree (anomaly_status);


--
-- Name: carpool_status_carpool_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE UNIQUE INDEX carpool_status_carpool_id_idx ON carpool_v2.status USING btree (carpool_id);


--
-- Name: carpool_status_fraud_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpool_status_fraud_idx ON carpool_v2.status USING btree (fraud_status);


--
-- Name: carpool_terms_violation_error_labels_carpool_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE UNIQUE INDEX carpool_terms_violation_error_labels_carpool_id_idx ON carpool_v2.terms_violation_error_labels USING btree (carpool_id);


--
-- Name: carpool_v2_carpools_uuid_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE UNIQUE INDEX carpool_v2_carpools_uuid_idx ON carpool_v2.carpools USING btree (uuid);


--
-- Name: carpools_end_datetime_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpools_end_datetime_idx ON carpool_v2.carpools USING btree (end_datetime);


--
-- Name: carpools_operator_trip_id_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX carpools_operator_trip_id_idx ON carpool_v2.carpools USING btree (operator_trip_id);


--
-- Name: created_at_idx; Type: INDEX; Schema: carpool_v2; Owner: -
--

CREATE INDEX created_at_idx ON carpool_v2.requests USING btree (created_at) INCLUDE (created_at) WITH (deduplicate_items='true');


--
-- Name: cee_application_id_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_application_id_idx ON cee.labels USING btree (cee_application_id);


--
-- Name: cee_atype_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_atype_idx ON cee.cee_applications USING btree (is_specific);


--
-- Name: cee_datetime_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_datetime_idx ON cee.cee_applications USING btree (datetime);


--
-- Name: cee_deleted_applications_datetime_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_deleted_applications_datetime_idx ON cee.cee_deleted_applications USING btree (datetime);


--
-- Name: cee_deleted_applications_driving_license_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_deleted_applications_driving_license_idx ON cee.cee_deleted_applications USING btree (driving_license);


--
-- Name: cee_deleted_applications_identity_key_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_deleted_applications_identity_key_idx ON cee.cee_deleted_applications USING btree (identity_key);


--
-- Name: cee_deleted_applications_is_specific_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_deleted_applications_is_specific_idx ON cee.cee_deleted_applications USING btree (is_specific);


--
-- Name: cee_deleted_applications_journey_type_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_deleted_applications_journey_type_idx ON cee.cee_deleted_applications USING btree (journey_type);


--
-- Name: cee_deleted_applications_operator_id_journey_type_last_name_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE UNIQUE INDEX cee_deleted_applications_operator_id_journey_type_last_name_idx ON cee.cee_deleted_applications USING btree (operator_id, journey_type, last_name_trunc, phone_trunc) WHERE (is_specific = true);


--
-- Name: cee_deleted_applications_operator_id_operator_journey_id_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE UNIQUE INDEX cee_deleted_applications_operator_id_operator_journey_id_idx ON cee.cee_deleted_applications USING btree (operator_id, operator_journey_id) WHERE ((is_specific = false) AND (journey_type = 'short'::cee.journey_type_enum));


--
-- Name: cee_deleted_applications_phone_trunc_last_name_trunc_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_deleted_applications_phone_trunc_last_name_trunc_idx ON cee.cee_deleted_applications USING btree (phone_trunc, last_name_trunc);


--
-- Name: cee_error_datetime_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_error_datetime_idx ON cee.cee_application_errors USING btree (created_at);


--
-- Name: cee_identity_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_identity_idx ON cee.cee_applications USING btree (phone_trunc, last_name_trunc);


--
-- Name: cee_identity_key_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_identity_key_idx ON cee.cee_applications USING btree (identity_key);


--
-- Name: cee_jtype_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_jtype_idx ON cee.cee_applications USING btree (journey_type);


--
-- Name: cee_license_idx; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX cee_license_idx ON cee.cee_applications USING btree (driving_license);


--
-- Name: cee_operator_id_journey_type_is_specific_uniqueness; Type: INDEX; Schema: cee; Owner: -
--

CREATE UNIQUE INDEX cee_operator_id_journey_type_is_specific_uniqueness ON cee.cee_applications USING btree (operator_id, journey_type, last_name_trunc, phone_trunc) WHERE (is_specific = true);


--
-- Name: cee_operator_id_operator_journey_id_on_short; Type: INDEX; Schema: cee; Owner: -
--

CREATE UNIQUE INDEX cee_operator_id_operator_journey_id_on_short ON cee.cee_applications USING btree (operator_id, operator_journey_id) WHERE ((is_specific = false) AND (journey_type = 'short'::cee.journey_type_enum));


--
-- Name: idx_cee_deleted_applications_deleted_at; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX idx_cee_deleted_applications_deleted_at ON cee.cee_deleted_applications USING btree (deleted_at);


--
-- Name: idx_cee_deleted_applications_uuid; Type: INDEX; Schema: cee; Owner: -
--

CREATE INDEX idx_cee_deleted_applications_uuid ON cee.cee_deleted_applications USING btree (_id);


--
-- Name: access_log_certificate_id_idx; Type: INDEX; Schema: certificate; Owner: -
--

CREATE INDEX access_log_certificate_id_idx ON certificate.access_log USING btree (certificate_id);


--
-- Name: certificates_new_identity_uuid_operator_id_idx; Type: INDEX; Schema: certificate; Owner: -
--

CREATE INDEX certificates_new_identity_uuid_operator_id_idx ON certificate.certificates USING btree (identity_uuid, operator_id);


--
-- Name: certificates_new_uuid_idx; Type: INDEX; Schema: certificate; Owner: -
--

CREATE UNIQUE INDEX certificates_new_uuid_idx ON certificate.certificates USING btree (uuid);


--
-- Name: companies_siren_idx; Type: INDEX; Schema: company; Owner: -
--

CREATE INDEX companies_siren_idx ON company.companies USING btree (siren);


--
-- Name: companies_siret_idx; Type: INDEX; Schema: company; Owner: -
--

CREATE UNIQUE INDEX companies_siret_idx ON company.companies USING btree (siret);


--
-- Name: 571ce4889425f9a233f71b2f5701fe23; Type: INDEX; Schema: dashboard_stats; Owner: -
--

CREATE UNIQUE INDEX "571ce4889425f9a233f71b2f5701fe23" ON dashboard_stats.operators_by_day USING btree (territory_id, direction, start_date, operator_id);


--
-- Name: carpools_by_day_idx; Type: INDEX; Schema: dashboard_stats; Owner: -
--

CREATE INDEX carpools_by_day_idx ON dashboard_stats.carpools_by_day USING btree ("from", "to", start_date, operator_id);


--
-- Name: d194abdc3501eae82bd40f6017fa268d; Type: INDEX; Schema: dashboard_stats; Owner: -
--

CREATE UNIQUE INDEX d194abdc3501eae82bd40f6017fa268d ON dashboard_stats.operators_by_month USING btree (year, month, territory_id, direction, operator_id);


--
-- Name: operators_by_day_idx; Type: INDEX; Schema: dashboard_stats; Owner: -
--

CREATE INDEX operators_by_day_idx ON dashboard_stats.operators_by_day USING btree (territory_id, direction, start_date, operator_id);


--
-- Name: operators_by_month_idx; Type: INDEX; Schema: dashboard_stats; Owner: -
--

CREATE INDEX operators_by_month_idx ON dashboard_stats.operators_by_month USING btree (year, month, territory_id, direction, operator_id);


--
-- Name: exports_status_idx; Type: INDEX; Schema: export; Owner: -
--

CREATE INDEX exports_status_idx ON export.exports USING btree (status) WHERE ((status)::text = 'pending'::text);


--
-- Name: exports_uuid_idx; Type: INDEX; Schema: export; Owner: -
--

CREATE UNIQUE INDEX exports_uuid_idx ON export.exports USING btree (uuid);


--
-- Name: logs_export_id_idx; Type: INDEX; Schema: export; Owner: -
--

CREATE INDEX logs_export_id_idx ON export.logs USING btree (export_id);


--
-- Name: 26727df51d31fdd9cb80630d1b5cb0a9; Type: INDEX; Schema: fraud; Owner: -
--

CREATE UNIQUE INDEX "26727df51d31fdd9cb80630d1b5cb0a9" ON fraud.users_intraday_role_change_stats USING btree (user_identity_key);


--
-- Name: 2f00554b5387f8b1f1daaca3a8362e88; Type: INDEX; Schema: fraud; Owner: -
--

CREATE UNIQUE INDEX "2f00554b5387f8b1f1daaca3a8362e88" ON fraud.users_statistics USING btree (user_identity_key);


--
-- Name: labels_carpool_id_label_idx; Type: INDEX; Schema: fraudcheck; Owner: -
--

CREATE UNIQUE INDEX labels_carpool_id_label_idx ON fraudcheck.labels USING btree (carpool_id, label);


--
-- Name: oui_departure_date_end_date_unique_index; Type: INDEX; Schema: fraudcheck; Owner: -
--

CREATE UNIQUE INDEX oui_departure_date_end_date_unique_index ON fraudcheck.phone_insights_detailed USING btree (operator_user_id, departure_date, end_date) WITH (deduplicate_items='true');


--
-- Name: phone_insights_detailed_phone_trunc_departure_date_end_date_idx; Type: INDEX; Schema: fraudcheck; Owner: -
--

CREATE UNIQUE INDEX phone_insights_detailed_phone_trunc_departure_date_end_date_idx ON fraudcheck.phone_insights_detailed USING btree (phone_trunc, departure_date, end_date) WITH (deduplicate_items='true');


--
-- Name: phone_insights_phone_trunc_departure_date_end_date_idx; Type: INDEX; Schema: fraudcheck; Owner: -
--

CREATE UNIQUE INDEX phone_insights_phone_trunc_departure_date_end_date_idx ON fraudcheck.phone_insights USING btree (phone_trunc, departure_date, end_date);


--
-- Name: potential_triangular_patterns_id_groupe_phone_trunc_idx; Type: INDEX; Schema: fraudcheck; Owner: -
--

CREATE UNIQUE INDEX potential_triangular_patterns_id_groupe_phone_trunc_idx ON fraudcheck.potential_triangular_patterns USING btree (id, groupe, phone_trunc);


--
-- Name: pt_departure_date_end_date_unique_index; Type: INDEX; Schema: fraudcheck; Owner: -
--

CREATE UNIQUE INDEX pt_departure_date_end_date_unique_index ON fraudcheck.triangular_patterns USING btree (phone_trunc, departure_date, end_date) WITH (deduplicate_items='true');


--
-- Name: triangular_patterns_phone_trunc_departure_date_end_date_idx; Type: INDEX; Schema: fraudcheck; Owner: -
--

CREATE UNIQUE INDEX triangular_patterns_phone_trunc_departure_date_end_date_idx ON fraudcheck.triangular_patterns USING btree (phone_trunc, departure_date, end_date);


--
-- Name: users_3_months_patterns_id_phone_trunc_idx; Type: INDEX; Schema: fraudcheck; Owner: -
--

CREATE UNIQUE INDEX users_3_months_patterns_id_phone_trunc_idx ON fraudcheck.users_3_months_patterns USING btree (id, phone_trunc);


--
-- Name: year_month_unique_index; Type: INDEX; Schema: fraudcheck; Owner: -
--

CREATE UNIQUE INDEX year_month_unique_index ON fraudcheck.user_phone_change_history USING btree (year_month) WITH (deduplicate_items='true');


--
-- Name: geo_com_evolution_mod_index; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_com_evolution_mod_index ON geo.com_evolution USING btree (mod);


--
-- Name: geo_com_evolution_new_com_index; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_com_evolution_new_com_index ON geo.com_evolution USING btree (new_com);


--
-- Name: geo_com_evolution_old_com_index; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_com_evolution_old_com_index ON geo.com_evolution USING btree (old_com);


--
-- Name: geo_perimeters_aom_idx; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_aom_idx ON geo.perimeters USING btree (aom);


--
-- Name: geo_perimeters_arr_idx; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_arr_idx ON geo.perimeters USING btree (arr);


--
-- Name: geo_perimeters_centroid_geom_index; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_centroid_geom_index ON geo.perimeters_centroid USING gist (geom);


--
-- Name: geo_perimeters_centroid_id_index; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_centroid_id_index ON geo.perimeters_centroid USING btree (id);


--
-- Name: geo_perimeters_centroid_index; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_centroid_index ON geo.perimeters USING gist (centroid);


--
-- Name: geo_perimeters_dep_idx; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_dep_idx ON geo.perimeters USING btree (dep);


--
-- Name: geo_perimeters_epci_idx; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_epci_idx ON geo.perimeters USING btree (epci);


--
-- Name: geo_perimeters_geom_index; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_geom_index ON geo.perimeters USING gist (geom);


--
-- Name: geo_perimeters_geom_simple_index; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_geom_simple_index ON geo.perimeters USING gist (geom_simple);


--
-- Name: geo_perimeters_id_index; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_id_index ON geo.perimeters USING btree (id);


--
-- Name: geo_perimeters_reg_idx; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_reg_idx ON geo.perimeters USING btree (reg);


--
-- Name: geo_perimeters_surface_idx; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_surface_idx ON geo.perimeters USING btree (surface);


--
-- Name: geo_perimeters_year_idx; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX geo_perimeters_year_idx ON geo.perimeters USING btree (year);


--
-- Name: perimeters_com_idx; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX perimeters_com_idx ON geo.perimeters USING btree (com);


--
-- Name: territory_search_ts_idx; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX territory_search_ts_idx ON geo.territory_search USING gin (ts);


--
-- Name: tmp_country; Type: INDEX; Schema: geo; Owner: -
--

CREATE INDEX tmp_country ON geo.perimeters USING btree (country);


--
-- Name: perimeters_aggregate_idx; Type: INDEX; Schema: geo_stats; Owner: -
--

CREATE INDEX perimeters_aggregate_idx ON geo_stats.perimeters_aggregate USING btree (year, type, code);


--
-- Name: tracking_type_created_at_idx; Type: INDEX; Schema: honor; Owner: -
--

CREATE INDEX tracking_type_created_at_idx ON honor.tracking USING btree (type, created_at);


--
-- Name: carpool_by_day_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX carpool_by_day_idx ON observatoire_stats.carpool_by_day USING btree ("from", "to", start_date);


--
-- Name: carpool_incentive_by_day_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX carpool_incentive_by_day_idx ON observatoire_stats.carpool_incentive_by_day USING btree ("from", "to", start_date);


--
-- Name: carpool_newcomer_by_day_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX carpool_newcomer_by_day_idx ON observatoire_stats.carpool_newcomer_by_day USING btree ("from", "to", start_date);


--
-- Name: directions_by_day_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX directions_by_day_idx ON observatoire_stats.directions_by_day USING btree (code, type, direction, start_date);


--
-- Name: directions_incentive_by_day_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX directions_incentive_by_day_idx ON observatoire_stats.directions_incentive_by_day USING btree (code, type, direction, start_date);


--
-- Name: directions_newcomer_by_day_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX directions_newcomer_by_day_idx ON observatoire_stats.directions_newcomer_by_day USING btree (code, type, direction, start_date);


--
-- Name: distribution_by_month_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX distribution_by_month_idx ON observatoire_stats.distribution_by_month USING btree (year, month, code, type, direction);


--
-- Name: distribution_by_semester_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX distribution_by_semester_idx ON observatoire_stats.distribution_by_semester USING btree (year, semester, code, type, direction);


--
-- Name: distribution_by_trimester_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX distribution_by_trimester_idx ON observatoire_stats.distribution_by_trimester USING btree (year, trimester, code, type, direction);


--
-- Name: distribution_by_year_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX distribution_by_year_idx ON observatoire_stats.distribution_by_year USING btree (year, code, type, direction);


--
-- Name: distribution_distances_by_day_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX distribution_distances_by_day_idx ON observatoire_stats.distribution_distances_by_day USING btree (code, type, direction, start_date, dist_classes);


--
-- Name: distribution_hours_by_day_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX distribution_hours_by_day_idx ON observatoire_stats.distribution_hours_by_day USING btree (code, type, direction, start_date, hour);


--
-- Name: incentive_by_month_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX incentive_by_month_idx ON observatoire_stats.incentive_by_month USING btree (year, month, type, code, direction);


--
-- Name: incentive_by_semester_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX incentive_by_semester_idx ON observatoire_stats.incentive_by_semester USING btree (year, semester, type, code, direction);


--
-- Name: incentive_by_trimester_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX incentive_by_trimester_idx ON observatoire_stats.incentive_by_trimester USING btree (year, trimester, type, code, direction);


--
-- Name: incentive_by_year_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX incentive_by_year_idx ON observatoire_stats.incentive_by_year USING btree (year, type, code, direction);


--
-- Name: newcomer_by_month_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX newcomer_by_month_idx ON observatoire_stats.newcomer_by_month USING btree (year, month, code, type, direction);


--
-- Name: newcomer_by_semester_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX newcomer_by_semester_idx ON observatoire_stats.newcomer_by_semester USING btree (year, semester, code, type, direction);


--
-- Name: newcomer_by_trimester_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX newcomer_by_trimester_idx ON observatoire_stats.newcomer_by_trimester USING btree (year, trimester, code, type, direction);


--
-- Name: newcomer_by_year_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX newcomer_by_year_idx ON observatoire_stats.newcomer_by_year USING btree (year, code, type, direction);


--
-- Name: observatoire_stats_perimeters_aggregate_geom_index; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX observatoire_stats_perimeters_aggregate_geom_index ON observatoire_stats.perimeters_aggregate USING gist (geom);


--
-- Name: observatoire_stats_perimeters_aggregate_id_index; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX observatoire_stats_perimeters_aggregate_id_index ON observatoire_stats.perimeters_aggregate USING btree (id);


--
-- Name: occupation_by_month_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX occupation_by_month_idx ON observatoire_stats.occupation_by_month USING btree (year, month, code, type, direction);


--
-- Name: occupation_by_semester_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX occupation_by_semester_idx ON observatoire_stats.occupation_by_semester USING btree (year, semester, code, type, direction);


--
-- Name: occupation_by_trimester_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX occupation_by_trimester_idx ON observatoire_stats.occupation_by_trimester USING btree (year, trimester, code, type, direction);


--
-- Name: occupation_by_year_idx; Type: INDEX; Schema: observatoire_stats; Owner: -
--

CREATE INDEX occupation_by_year_idx ON observatoire_stats.occupation_by_year USING btree (year, code, type, direction);


--
-- Name: monthly_distribution_id_index; Type: INDEX; Schema: observatory; Owner: -
--

CREATE INDEX monthly_distribution_id_index ON observatory.monthly_distribution USING btree (id);


--
-- Name: monthly_flux_id_index; Type: INDEX; Schema: observatory; Owner: -
--

CREATE INDEX monthly_flux_id_index ON observatory.monthly_flux USING btree (id);


--
-- Name: monthly_occupation_id_index; Type: INDEX; Schema: observatory; Owner: -
--

CREATE INDEX monthly_occupation_id_index ON observatory.monthly_occupation USING btree (id);


--
-- Name: observatory_aires_covoiturage_geom_index; Type: INDEX; Schema: observatory; Owner: -
--

CREATE INDEX observatory_aires_covoiturage_geom_index ON observatory.aires_covoiturage USING gist (geom);


--
-- Name: observatory_aires_covoiturage_id_index; Type: INDEX; Schema: observatory; Owner: -
--

CREATE INDEX observatory_aires_covoiturage_id_index ON observatory.aires_covoiturage USING btree (id);


--
-- Name: observatory_incentive_campaigns_id_index; Type: INDEX; Schema: observatory; Owner: -
--

CREATE INDEX observatory_incentive_campaigns_id_index ON observatory.incentive_campaigns USING btree (id);


--
-- Name: observatory_perimeters_aggregate_geom_index; Type: INDEX; Schema: observatory; Owner: -
--

CREATE INDEX observatory_perimeters_aggregate_geom_index ON observatory.perimeters_aggregate USING gist (geom);


--
-- Name: observatory_perimeters_aggregate_id_index; Type: INDEX; Schema: observatory; Owner: -
--

CREATE INDEX observatory_perimeters_aggregate_id_index ON observatory.perimeters_aggregate USING btree (id);


--
-- Name: operators_siret_idx; Type: INDEX; Schema: operator; Owner: -
--

CREATE INDEX operators_siret_idx ON operator.operators USING btree (siret);


--
-- Name: operators_uuid_idx; Type: INDEX; Schema: operator; Owner: -
--

CREATE INDEX operators_uuid_idx ON operator.operators USING btree (uuid);


--
-- Name: thumbnails_operator_id_idx; Type: INDEX; Schema: operator; Owner: -
--

CREATE INDEX thumbnails_operator_id_idx ON operator.thumbnails USING btree (operator_id);


--
-- Name: external_author_territory_start_key; Type: INDEX; Schema: policy; Owner: -
--

CREATE UNIQUE INDEX external_author_territory_start_key ON policy.external USING btree (COALESCE(created_by_operator_id, 0), COALESCE(created_by_territory_id, 0), (
CASE
    WHEN ((territory_type)::text = ANY (ARRAY[('epci'::character varying)::text, ('aom'::character varying)::text])) THEN 'siren'::character varying
    ELSE territory_type
END), territory_code, date_debut) WHERE (deleted_at IS NULL);


--
-- Name: external_operator_ids_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX external_operator_ids_idx ON policy.external USING gin (operator_ids);


--
-- Name: external_validated_territory_start_key; Type: INDEX; Schema: policy; Owner: -
--

CREATE UNIQUE INDEX external_validated_territory_start_key ON policy.external USING btree ((
CASE
    WHEN ((territory_type)::text = ANY (ARRAY[('epci'::character varying)::text, ('aom'::character varying)::text])) THEN 'siren'::character varying
    ELSE territory_type
END), territory_code, date_debut) WHERE (((status)::text = ANY (ARRAY[('validated'::character varying)::text, ('published'::character varying)::text])) AND (deleted_at IS NULL));


--
-- Name: incentives_carpool_id_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX incentives_carpool_id_idx ON policy.incentives USING btree (carpool_id);


--
-- Name: incentives_datetime_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX incentives_datetime_idx ON policy.incentives USING btree (datetime);


--
-- Name: incentives_policy_id_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX incentives_policy_id_idx ON policy.incentives USING btree (policy_id);


--
-- Name: incentives_state_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX incentives_state_idx ON policy.incentives USING btree (state);


--
-- Name: incentives_status_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX incentives_status_idx ON policy.incentives USING btree (status);


--
-- Name: lock_stopped_at_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX lock_stopped_at_idx ON policy.lock USING btree (stopped_at);


--
-- Name: policies_territory_id_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX policies_territory_id_idx ON policy.policies USING btree (territory_id);


--
-- Name: policy_incentives_operator_operator_journey_id_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX policy_incentives_operator_operator_journey_id_idx ON policy.incentives USING btree (operator_id, operator_journey_id);


--
-- Name: policy_incentives_policy_operator_operator_journey_id_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE UNIQUE INDEX policy_incentives_policy_operator_operator_journey_id_idx ON policy.incentives USING btree (policy_id, operator_id, operator_journey_id);


--
-- Name: policy_meta_id_key; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX policy_meta_id_key ON policy.policy_metas USING btree (policy_id, key);


--
-- Name: policy_meta_incentive; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX policy_meta_incentive ON policy.policy_metas USING btree (datetime);


--
-- Name: policy_metas_policy_id_idx; Type: INDEX; Schema: policy; Owner: -
--

CREATE INDEX policy_metas_policy_id_idx ON policy.policy_metas USING btree (policy_id);


--
-- Name: territory_group_deleted_idx; Type: INDEX; Schema: territory; Owner: -
--

CREATE INDEX territory_group_deleted_idx ON territory.territory_group USING btree (deleted_at);


--
-- Name: territory_group_name_idx; Type: INDEX; Schema: territory; Owner: -
--

CREATE INDEX territory_group_name_idx ON territory.territory_group USING btree (name);


--
-- Name: territory_group_selector_group_idx; Type: INDEX; Schema: territory; Owner: -
--

CREATE INDEX territory_group_selector_group_idx ON territory.territory_group_selector USING btree (territory_group_id);


--
-- Name: territory_group_selector_idx; Type: INDEX; Schema: territory; Owner: -
--

CREATE UNIQUE INDEX territory_group_selector_idx ON territory.territory_group_selector USING btree (territory_group_id, selector_type, selector_value);


--
-- Name: users touch_users_updated_at; Type: TRIGGER; Schema: auth; Owner: -
--

CREATE TRIGGER touch_users_updated_at BEFORE UPDATE ON auth.users FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: carpools touch_carpool_updated_at; Type: TRIGGER; Schema: carpool_v2; Owner: -
--

CREATE TRIGGER touch_carpool_updated_at BEFORE UPDATE ON carpool_v2.carpools FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: geo touch_geo_updated_at; Type: TRIGGER; Schema: carpool_v2; Owner: -
--

CREATE TRIGGER touch_geo_updated_at BEFORE UPDATE ON carpool_v2.geo FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: status touch_status_updated_at; Type: TRIGGER; Schema: carpool_v2; Owner: -
--

CREATE TRIGGER touch_status_updated_at BEFORE UPDATE ON carpool_v2.status FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: cee_applications touch_cee_updated_at; Type: TRIGGER; Schema: cee; Owner: -
--

CREATE TRIGGER touch_cee_updated_at BEFORE UPDATE ON cee.cee_applications FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: certificates touch_certificates_updated_at; Type: TRIGGER; Schema: certificate; Owner: -
--

CREATE TRIGGER touch_certificates_updated_at BEFORE UPDATE ON certificate.certificates FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: exports touch_exports_updated_at; Type: TRIGGER; Schema: export; Owner: -
--

CREATE TRIGGER touch_exports_updated_at BEFORE UPDATE ON export.exports FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: operators touch_operators_updated_at; Type: TRIGGER; Schema: operator; Owner: -
--

CREATE TRIGGER touch_operators_updated_at BEFORE UPDATE ON operator.operators FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: policies touch_policies_updated_at; Type: TRIGGER; Schema: policy; Owner: -
--

CREATE TRIGGER touch_policies_updated_at BEFORE UPDATE ON policy.policies FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: policy_metas touch_policy_meta_updated_at; Type: TRIGGER; Schema: policy; Owner: -
--

CREATE TRIGGER touch_policy_meta_updated_at BEFORE UPDATE ON policy.policy_metas FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: territory_group territory_group_search_sync; Type: TRIGGER; Schema: territory; Owner: -
--

CREATE TRIGGER territory_group_search_sync AFTER INSERT OR DELETE OR UPDATE ON territory.territory_group FOR EACH ROW EXECUTE FUNCTION territory.sync_territory_search();


--
-- Name: territory_group touch_territory_group_updated_at; Type: TRIGGER; Schema: territory; Owner: -
--

CREATE TRIGGER touch_territory_group_updated_at BEFORE UPDATE ON territory.territory_group FOR EACH ROW EXECUTE FUNCTION common.touch_updated_at();


--
-- Name: labels labels_carpool_id_fkey; Type: FK CONSTRAINT; Schema: anomaly; Owner: -
--

ALTER TABLE ONLY anomaly.labels
    ADD CONSTRAINT labels_carpool_id_fkey FOREIGN KEY (carpool_id) REFERENCES carpool_v2.carpools(_id) NOT VALID;


--
-- Name: user_scopes user_scopes_operator_id_fkey; Type: FK CONSTRAINT; Schema: auth; Owner: -
--

ALTER TABLE ONLY auth.user_scopes
    ADD CONSTRAINT user_scopes_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES operator.operators(_id);


--
-- Name: user_scopes user_scopes_territory_id_fkey; Type: FK CONSTRAINT; Schema: auth; Owner: -
--

ALTER TABLE ONLY auth.user_scopes
    ADD CONSTRAINT user_scopes_territory_id_fkey FOREIGN KEY (territory_id) REFERENCES territory.territory_group(_id);


--
-- Name: user_scopes user_scopes_user_id_fkey; Type: FK CONSTRAINT; Schema: auth; Owner: -
--

ALTER TABLE ONLY auth.user_scopes
    ADD CONSTRAINT user_scopes_user_id_fkey FOREIGN KEY (user_id) REFERENCES auth.users(_id) ON DELETE CASCADE;


--
-- Name: carpools carpools_operator_id_fkey; Type: FK CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.carpools
    ADD CONSTRAINT carpools_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES operator.operators(_id);


--
-- Name: geo geo_carpool_id_fkey; Type: FK CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.geo
    ADD CONSTRAINT geo_carpool_id_fkey FOREIGN KEY (carpool_id) REFERENCES carpool_v2.carpools(_id);


--
-- Name: operator_incentive_counterparts operator_incentive_counterparts_carpool_id_fkey; Type: FK CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.operator_incentive_counterparts
    ADD CONSTRAINT operator_incentive_counterparts_carpool_id_fkey FOREIGN KEY (carpool_id) REFERENCES carpool_v2.carpools(_id);


--
-- Name: operator_incentives operator_incentives_carpool_id_fkey; Type: FK CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.operator_incentives
    ADD CONSTRAINT operator_incentives_carpool_id_fkey FOREIGN KEY (carpool_id) REFERENCES carpool_v2.carpools(_id);


--
-- Name: requests requests_carpool_id_fkey; Type: FK CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.requests
    ADD CONSTRAINT requests_carpool_id_fkey FOREIGN KEY (carpool_id) REFERENCES carpool_v2.carpools(_id);


--
-- Name: requests requests_operator_id_fkey; Type: FK CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.requests
    ADD CONSTRAINT requests_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES operator.operators(_id);


--
-- Name: status status_carpool_id_fkey; Type: FK CONSTRAINT; Schema: carpool_v2; Owner: -
--

ALTER TABLE ONLY carpool_v2.status
    ADD CONSTRAINT status_carpool_id_fkey FOREIGN KEY (carpool_id) REFERENCES carpool_v2.carpools(_id);


--
-- Name: cee_application_errors cee_application_errors_operator_id_fkey; Type: FK CONSTRAINT; Schema: cee; Owner: -
--

ALTER TABLE ONLY cee.cee_application_errors
    ADD CONSTRAINT cee_application_errors_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES operator.operators(_id);


--
-- Name: cee_applications cee_applications_operator_id_fkey; Type: FK CONSTRAINT; Schema: cee; Owner: -
--

ALTER TABLE ONLY cee.cee_applications
    ADD CONSTRAINT cee_applications_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES operator.operators(_id);


--
-- Name: logs logs_export_id_fkey; Type: FK CONSTRAINT; Schema: export; Owner: -
--

ALTER TABLE ONLY export.logs
    ADD CONSTRAINT logs_export_id_fkey FOREIGN KEY (export_id) REFERENCES export.exports(_id) ON DELETE CASCADE;


--
-- Name: labels labels_carpool_id_fkey; Type: FK CONSTRAINT; Schema: fraudcheck; Owner: -
--

ALTER TABLE ONLY fraudcheck.labels
    ADD CONSTRAINT labels_carpool_id_fkey FOREIGN KEY (carpool_id) REFERENCES carpool_v2.carpools(_id) NOT VALID;


--
-- Name: thumbnails thumbnails_operator_id_fkey; Type: FK CONSTRAINT; Schema: operator; Owner: -
--

ALTER TABLE ONLY operator.thumbnails
    ADD CONSTRAINT thumbnails_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES operator.operators(_id) ON DELETE CASCADE;


--
-- Name: external external_created_by_operator_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_created_by_operator_id_fkey FOREIGN KEY (created_by_operator_id) REFERENCES operator.operators(_id);


--
-- Name: external external_created_by_territory_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_created_by_territory_id_fkey FOREIGN KEY (created_by_territory_id) REFERENCES territory.territory_group(_id);


--
-- Name: external external_created_by_user_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_created_by_user_id_fkey FOREIGN KEY (created_by_user_id) REFERENCES auth.users(_id) ON DELETE SET NULL;


--
-- Name: external external_deleted_by_operator_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_deleted_by_operator_id_fkey FOREIGN KEY (deleted_by_operator_id) REFERENCES operator.operators(_id);


--
-- Name: external external_deleted_by_territory_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_deleted_by_territory_id_fkey FOREIGN KEY (deleted_by_territory_id) REFERENCES territory.territory_group(_id);


--
-- Name: external external_deleted_by_user_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_deleted_by_user_id_fkey FOREIGN KEY (deleted_by_user_id) REFERENCES auth.users(_id) ON DELETE SET NULL;


--
-- Name: external external_published_by_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_published_by_fkey FOREIGN KEY (published_by) REFERENCES auth.users(_id) ON DELETE SET NULL;


--
-- Name: external external_rejected_by_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_rejected_by_fkey FOREIGN KEY (rejected_by) REFERENCES auth.users(_id) ON DELETE SET NULL;


--
-- Name: external external_updated_by_operator_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_updated_by_operator_id_fkey FOREIGN KEY (updated_by_operator_id) REFERENCES operator.operators(_id);


--
-- Name: external external_updated_by_territory_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_updated_by_territory_id_fkey FOREIGN KEY (updated_by_territory_id) REFERENCES territory.territory_group(_id);


--
-- Name: external external_updated_by_user_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_updated_by_user_id_fkey FOREIGN KEY (updated_by_user_id) REFERENCES auth.users(_id) ON DELETE SET NULL;


--
-- Name: external external_validated_by_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.external
    ADD CONSTRAINT external_validated_by_fkey FOREIGN KEY (validated_by) REFERENCES auth.users(_id) ON DELETE SET NULL;


--
-- Name: incentives incentives_operator_id_fkey; Type: FK CONSTRAINT; Schema: policy; Owner: -
--

ALTER TABLE ONLY policy.incentives
    ADD CONSTRAINT incentives_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES operator.operators(_id);


--
-- Name: territory_group territory_group_company_fk; Type: FK CONSTRAINT; Schema: territory; Owner: -
--

ALTER TABLE ONLY territory.territory_group
    ADD CONSTRAINT territory_group_company_fk FOREIGN KEY (company_id) REFERENCES company.companies(_id);


--
-- Name: territory_group_selector territory_group_selector_territory_fk; Type: FK CONSTRAINT; Schema: territory; Owner: -
--

ALTER TABLE ONLY territory.territory_group_selector
    ADD CONSTRAINT territory_group_selector_territory_fk FOREIGN KEY (territory_group_id) REFERENCES territory.territory_group(_id);


--
-- Name: territory_perimeters territory_perimeters_territory_id_fkey; Type: FK CONSTRAINT; Schema: territory; Owner: -
--

ALTER TABLE ONLY territory.territory_perimeters
    ADD CONSTRAINT territory_perimeters_territory_id_fkey FOREIGN KEY (territory_id) REFERENCES territory.territory_group(_id);

-- carpool v1 : table venue du dump historique de la prod, absente des bases neuves.
DO $$
BEGIN
  IF to_regclass('carpool.carpools') IS NOT NULL THEN
    EXECUTE 'CREATE VIEW dlk_export.carpool_carpools AS
 SELECT _id, created_at, acquisition_id, operator_id, trip_id, operator_trip_id, is_driver, operator_class,
    datetime, duration, start_position, end_position, distance, seats, operator_journey_id, cost, meta,
    (status)::text AS status, start_territory_id, end_territory_id, start_geo_code, end_geo_code, payment
   FROM carpool.carpools';
  END IF;
END
$$;

-- datalake_fdw : rôle créé par l'infra, absent des bases de test et de dev.
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'datalake_fdw') THEN
    GRANT USAGE ON SCHEMA dlk_export TO datalake_fdw;
    GRANT SELECT ON ALL TABLES IN SCHEMA dlk_export TO datalake_fdw;
    ALTER DEFAULT PRIVILEGES IN SCHEMA dlk_export GRANT SELECT ON TABLES TO datalake_fdw;
  END IF;
END
$$;
