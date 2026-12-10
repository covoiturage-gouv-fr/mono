{#
  Usagers par epci/dep/reg/country, rôle (driver, passenger, any) et mois, lus sur
  territory_users_month et territory_cohorts_month (k = 3). new_territory_users = primo
  territorial (même sens que new_users de mb_aom_monthly_user_acquisition) ; new_users =
  primo national, comme l'observatoire.
#}
{{ config(
  materialized='view',
  tags=['app_metabase', 'territory_monthly_users']
) }}

SELECT
  u.type                                                        AS perim,
  u.code,
  u.role,  -- noqa: RF04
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
  to_char(u.incremental_date, 'YYYY-MM')                        AS date,  -- noqa: RF04, LT05
  sum(u.new_territory_users)
    OVER (
      PARTITION BY u.type, u.code, u.role ORDER BY u.incremental_date
    )
    AS cumulative_territory_users,
  round(100.0 * u.regular_users / nullif(u.active_users, 0), 1) AS regular_pct,
  round(100.0 * c.retained_users / nullif(c.cohort_size, 0), 1)
    AS retention_3m_pct
FROM {{ ref('territory_users_month') }} AS u
LEFT JOIN {{ ref('territory_cohorts_month') }} AS c
  ON
    u.type = c.type
    AND u.code = c.code
    AND u.role = c.role
    AND u.incremental_date = c.incremental_date
    AND c.k = 3
WHERE u.type IN (
  {% for perim in mb_territory_perims() %}
    '{{ perim }}'{{ ',' if not loop.last }}
  {% endfor %}
)
