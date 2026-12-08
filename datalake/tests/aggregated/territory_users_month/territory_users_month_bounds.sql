-- Sous-ensembles des actifs et des trajets : un dépassement trahit un double comptage.
{{ config(severity='warn', tags=['aggregated', 'users']) }}

SELECT type, code, role, incremental_date
FROM {{ ref('territory_users_month') }}
WHERE
  new_users > active_users
  OR new_territory_users > active_users
  OR regular_users > active_users
  OR regular_carpools > carpools
  OR seniority_lt_3m + seniority_3_6m + seniority_6_12m + seniority_12_24m + seniority_24m_plus
  != active_users
