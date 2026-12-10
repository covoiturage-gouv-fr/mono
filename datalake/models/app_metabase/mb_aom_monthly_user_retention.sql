{#
  Cohortes mensuelles par aom : usagers arrivés sur le territoire en cohort_month et part
  encore active k mois plus tard (k = 1, 3, 6, 12), lues sur territory_cohorts_month.
  - role = 'driver' / 'passenger' : arrivé DANS ce rôle, actif dans ce rôle à k mois.
  - role = 'any'                  : 1re apparition sur le territoire, tous rôles confondus.
#}
{{ config(
  materialized='view',
  tags=['app_metabase', 'aom_monthly_user_retention']
) }}

SELECT
  type                                                      AS perim,
  code,
  role,  -- noqa: RF04
  k,
  cohort_size,
  retained_users,
  to_char(cohort_month, 'YYYY-MM')                          AS cohort_month,
  to_char(incremental_date, 'YYYY-MM')                      AS date,  -- noqa: RF04, LT05
  round(100.0 * retained_users / nullif(cohort_size, 0), 1) AS retention_pct
FROM {{ ref('territory_cohorts_month') }}
WHERE type IN ('aom', 'aomreg')
