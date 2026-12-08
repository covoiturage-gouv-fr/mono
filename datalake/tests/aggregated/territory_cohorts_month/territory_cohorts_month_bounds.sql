-- Une cohorte ne peut pas retenir plus d'usagers qu'elle n'en compte.
{{ config(severity='warn', tags=['aggregated', 'users']) }}

SELECT type, code, role, cohort_month, k
FROM {{ ref('territory_cohorts_month') }}
WHERE retained_users > cohort_size OR k NOT IN (1, 3, 6, 12) OR type = 'com'
