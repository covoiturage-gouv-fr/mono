{#
  Cohortes territoriales (vue Comportements) : usagers arrivés sur le territoire en
  cohort_year/cohort_month et part encore active k mois plus tard (k = 1, 3, 6, 12),
  lues sur territory_cohorts_month. EPCI et au-delà seulement (pas de com en amont).
  aomreg exposé en aom. Pas de secret statistique à partir de l'EPCI, custom compris
  (décision du 2026-12-08).
#}
{{ config(
  materialized='incremental',
  incremental_strategy='delete+insert',
  unique_key=['type', 'code', 'role', 'cohort_year', 'cohort_month', 'k'],
  indexes=[
    {'columns': ['type', 'code', 'role', 'cohort_year', 'cohort_month', 'k'], 'unique': true}
  ],
  tags=['exposed', 'observatory', 'users'],
  pre_hook=(['{{ exposed_types_delete() }}'] if exposed_types() else [])
) }}

{% set type_map = [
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

cohorts AS (
  SELECT
    c.*,
    CASE c.type
      {% for model_type, exposed_type in exposed_type_map(type_map) %}
        WHEN '{{ model_type }}' THEN '{{ exposed_type }}'
      {% endfor %}
    END AS exposed_type
  FROM {{ ref('territory_cohorts_month') }} AS c
  WHERE
    c.type IN (
      {% for model_type, _ in exposed_type_map(type_map) %}
        '{{ model_type }}'{{ ',' if not loop.last }}
      {% endfor %}
    )
  {% if exposed_incremental() %}
      AND extract(YEAR FROM c.incremental_date) * 12
      + extract(MONTH FROM c.incremental_date)
      >= (SELECT lb.min_ym FROM lookback AS lb)
    {% endif %}
)

SELECT
  exposed_type                                               AS type,  -- noqa: RF04, LT05
  code,
  role,  -- noqa: RF04
  k,
  cohort_size,
  retained_users,
  extract(YEAR FROM cohort_month)::int                       AS cohort_year,
  extract(MONTH FROM cohort_month)::int                      AS cohort_month,
  extract(YEAR FROM incremental_date)::int                   AS year,
  extract(MONTH FROM incremental_date)::int                  AS month,  -- noqa: RF04, LT05
  round(retained_users::numeric / nullif(cohort_size, 0), 4) AS retention
FROM cohorts
