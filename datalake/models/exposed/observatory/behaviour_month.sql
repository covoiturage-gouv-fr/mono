{#
  Vue Comportements : indicateurs usager par territoire, rôle (driver, passenger, any) et
  mois, lus sur territory_users_month. aomreg exposé en aom, comme users_*.
  retention_3m : part de la cohorte de M-3 encore active en M (k = 3), NULL pour com.
  Secret statistique (décision du 2026-12-08) : aucun à partir de l'EPCI (custom compris) ;
  à la commune, dès qu'un rôle compte moins de 10 usagers actifs, les trois rôles ne gardent
  qu'actifs, primo national et trajets (comme users_*) : masquer un seul rôle se
  retrouverait par différence entre any et l'autre rôle.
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
    END AS exposed_type,
    coalesce(
      u.type = 'com'
      AND min(u.active_users)
        OVER (PARTITION BY u.type, u.code, u.incremental_date)
      < 10,
      FALSE
    )   AS masked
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
  u.carpools,
  c.cohort_size
    AS cohort_3m_size,
  c.retained_users
    AS cohort_3m_retained,
  CASE WHEN NOT u.masked THEN u.new_territory_users END
    AS new_territory_users,
  CASE WHEN NOT u.masked THEN u.regular_users END
    AS regular_users,
  CASE WHEN NOT u.masked THEN u.regular_carpools END
    AS regular_carpools,
  CASE WHEN NOT u.masked THEN u.carpools_q1 END                  AS carpools_q1,
  CASE WHEN NOT u.masked THEN u.carpools_median END
    AS carpools_median,
  CASE WHEN NOT u.masked THEN u.carpools_q3 END                  AS carpools_q3,
  CASE WHEN NOT u.masked THEN u.seniority_median_months END
    AS seniority_median_months,
  CASE WHEN NOT u.masked THEN u.seniority_lt_3m END
    AS seniority_lt_3m,
  CASE WHEN NOT u.masked THEN u.seniority_3_6m END
    AS seniority_3_6m,
  CASE WHEN NOT u.masked THEN u.seniority_6_12m END
    AS seniority_6_12m,
  CASE WHEN NOT u.masked THEN u.seniority_12_24m END
    AS seniority_12_24m,
  CASE WHEN NOT u.masked THEN u.seniority_24m_plus END
    AS seniority_24m_plus,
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
