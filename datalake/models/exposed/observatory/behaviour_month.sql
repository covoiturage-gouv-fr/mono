{#
  Vue Comportements : indicateurs usager par territoire, rôle (driver, passenger, any) et
  mois, lus sur territory_users_month. aomreg exposé en aom, comme users_*.
  retention_3m : part de la cohorte de M-3 encore active en M (k = 3), NULL pour com.
  Pas de secret statistique : décision du 2026-12-08 pour l'EPCI et au-delà.
#}
{{ config(
  materialized='incremental',
  incremental_strategy='delete+insert',
  unique_key=['year', 'month', 'type', 'code', 'role'],
  indexes=[
    {'columns': ['year', 'month', 'type', 'code', 'role'], 'unique': true},
    {'columns': ['type', 'code', 'role']}
  ],
  tags=['exposed', 'observatory', 'users'],
  pre_hook=(['{{ exposed_types_delete() }}'] if exposed_types() else [])
) }}

{% set type_map = [
  ('com', 'com'),
  ('epci', 'epci'),
  ('aom', 'aom'),
  ('aomreg', 'aom'),
  ('dep', 'dep'),
  ('reg', 'reg'),
  ('country', 'country'),
  ('custom', 'custom')
] %}

WITH
{% if exposed_incremental() %}
  lookback AS (
    SELECT max(year * 12 + month) - 1 AS min_ym FROM {{ this }}
  ),
{% endif %}

max_perim_year AS (
  SELECT max(year) AS y FROM {{ ref('perimeters_agg') }}
),

users_month AS (
  SELECT
    u.*,
    CASE u.type
      {% for model_type, exposed_type in exposed_type_map(type_map) %}
        WHEN '{{ model_type }}' THEN '{{ exposed_type }}'
      {% endfor %}
    END AS exposed_type
  FROM {{ ref('territory_users_month') }} AS u
  WHERE
    u.type IN (
      {% for model_type, _ in exposed_type_map(type_map) %}
        '{{ model_type }}'{{ ',' if not loop.last }}
      {% endfor %}
    )
  {% if exposed_incremental() %}
      AND u.year * 12 + u.month >= (SELECT lb.min_ym FROM lookback AS lb)
    {% endif %}
)

SELECT
  u.year,
  u.month,
  u.exposed_type                                                 AS type,  -- noqa: RF04, LT05
  u.code,
  p.libelle,
  u.role,
  u.active_users,
  u.new_users,
  u.new_territory_users,
  u.regular_users,
  u.carpools,
  u.regular_carpools,
  u.carpools_q1,
  u.carpools_median,
  u.carpools_q3,
  u.seniority_median_months,
  u.seniority_lt_3m,
  u.seniority_3_6m,
  u.seniority_6_12m,
  u.seniority_12_24m,
  u.seniority_24m_plus,
  c.cohort_size
    AS cohort_3m_size,
  c.retained_users
    AS cohort_3m_retained,
  round(c.retained_users::numeric / nullif(c.cohort_size, 0), 4) AS retention_3m
FROM users_month AS u
LEFT JOIN {{ ref('territory_cohorts_month') }} AS c
  ON
    u.type = c.type
    AND u.code = c.code
    AND u.role = c.role
    AND u.incremental_date = c.incremental_date
    AND c.k = 3
LEFT JOIN {{ perimeters_agg_all() }} AS p
  ON
    u.code = p.code
    AND u.exposed_type = p.type
    AND p.year = least(u.year, (SELECT mpy.y FROM max_perim_year AS mpy))
