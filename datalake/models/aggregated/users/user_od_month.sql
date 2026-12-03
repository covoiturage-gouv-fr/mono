{#
  Trajets mensuels par usager, rôle et paire d'arrondissements départ → arrivée. Projetée
  sur un périmètre par user_presence. active_days : bit n (0 = le 1er) à 1 si au moins un
  trajet ce jour-là sur la paire ; tient dans un int4 (bit 30 = le 31).
  Quirk : bâti sur le périmètre arr, il ignore les trajets géocodés sur un code commune PLM
  (75056, 69123, 13055).
#}
{{
  config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['user_id', 'role', 'start_arr', 'end_arr', 'incremental_date'],
    indexes=[
      { 'columns': ['user_id', 'role', 'start_arr', 'end_arr', 'incremental_date'], 'unique': true },
      { 'columns': ['incremental_date'] }
    ],
    tags=['aggregated', 'users', 'month', 'daily']
  )
}}

{% set lb = grain_lookback('month') %}

WITH filtered_carpools AS (
  {{ filtered_carpools(
    'arr', lookback_nb=lb.nb, lookback_unit=lb.unit, with_new_users=false
  ) }}
),

carpools_by_role AS (
  SELECT
    driver_key     AS user_id,
    'driver'::text AS role,  -- noqa: RF04
    start_code,
    end_code,
    carpool_datetime
  FROM filtered_carpools
  WHERE driver_key IS NOT NULL
  UNION ALL
  SELECT
    passenger_key     AS user_id,
    'passenger'::text AS role,  -- noqa: RF04
    start_code,
    end_code,
    carpool_datetime
  FROM filtered_carpools
  WHERE passenger_key IS NOT NULL
)

SELECT
  user_id,
  role,  -- noqa: RF04
  start_code                                                 AS start_arr,
  end_code                                                   AS end_arr,
  {{ incremental_columns('carpool_datetime', 'month') }},
  COUNT(*)                                                   AS carpools,
  BIT_OR(1 << (EXTRACT(DAY FROM carpool_datetime)::int - 1)) AS active_days
FROM carpools_by_role
GROUP BY 1, 2, 3, 4, {{ group_by_grain('month', 5) }}
