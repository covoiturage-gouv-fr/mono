-- Lecture du masque active_days de user_od_month (bit 0 = le 1er du mois).
-- active_days_list(mask) : jours actifs du mois, ex. 402653184 -> {28,29}.
-- active_days_count(mask) : nombre de jours actifs. Sur plusieurs paires, fusionner
-- d'abord : active_days_count(bit_or(active_days)), sinon un jour commun compte double.
CREATE OR REPLACE FUNCTION public.active_days_list(mask integer)
RETURNS integer []
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT coalesce(array_agg(d + 1 ORDER BY d), '{}')
  FROM generate_series(0, 30) AS d
  WHERE mask & (1 << d) <> 0;
$$;

CREATE OR REPLACE FUNCTION public.active_days_count(mask integer)
RETURNS integer
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT bit_count(mask::bit(32))::integer;
$$;
