-- Lecture du masque active_days de user_od_month (bit 0 = le 1er du mois).
-- Agrégats : ils fusionnent les masques (bit_or) avant de lire, un jour présent sur
-- plusieurs paires ne compte qu'une fois. Grouper par mois : un même bit vaut le même
-- jour du mois quel que soit le mois.
--   active_days_list(active_days)  -> jours actifs, ex. 402653184 -> {28,29}
--   active_days_count(active_days) -> nombre de jours actifs
CREATE OR REPLACE FUNCTION public.active_days_mask_list(mask integer)
RETURNS integer []
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT coalesce(array_agg(d + 1 ORDER BY d), '{}')
  FROM generate_series(0, 30) AS d
  WHERE mask & (1 << d) <> 0;
$$;

CREATE OR REPLACE FUNCTION public.active_days_mask_count(mask integer)
RETURNS integer
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
  SELECT bit_count(mask::bit(32))::integer;
$$;

CREATE OR REPLACE AGGREGATE public.active_days_list(integer) (
  SFUNC = int4or,
  STYPE = integer,
  INITCOND = '0',
  COMBINEFUNC = int4or,
  FINALFUNC = public.active_days_mask_list,
  PARALLEL = SAFE
);

CREATE OR REPLACE AGGREGATE public.active_days_count(integer) (
  SFUNC = int4or,
  STYPE = integer,
  INITCOND = '0',
  COMBINEFUNC = int4or,
  FINALFUNC = public.active_days_mask_count,
  PARALLEL = SAFE
);
