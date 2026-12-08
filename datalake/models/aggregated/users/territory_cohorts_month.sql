{#
  Cohortes territoriales : usagers dont le premier mois sur le territoire est cohort_month
  (cohort_size), et combien roulent encore sur le territoire k mois plus tard (retained_users),
  k = 1, 3, 6 et 12. Seuls les mois de la fenêtre de user_territory_presence sont recalculés.
  Rétention à 3 mois = retained_users / cohort_size pour k = 3 (au moins un trajet en M+3).
  Quirk : pas de com (volume ~20 fois plus gros, cohortes communales presque toutes sous le
  secret statistique) ; user_territory_first garde com pour territory_users_month.
#}
{{
  config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['type', 'code', 'role', 'cohort_month', 'k'],
    indexes=[
      { 'columns': ['type', 'code', 'role', 'cohort_month', 'k'], 'unique': true },
      { 'columns': ['incremental_date'] }
    ],
    tags=['aggregated', 'users', 'month', 'daily']
  )
}}

{% set ks = [1, 3, 6, 12] %}

WITH presence AS (
  SELECT * FROM {{ ref('user_territory_presence') }}
  WHERE type <> 'com'
),

months AS (
  SELECT DISTINCT incremental_date FROM presence
),

cohorts AS (
  SELECT
    f.type,
    f.code,
    f.role,
    f.first_month AS cohort_month,
    COUNT(*)      AS cohort_size
  FROM {{ ref('user_territory_first') }} AS f
  WHERE
    f.type <> 'com'
    AND f.first_month
    >= (SELECT MIN(mn.incremental_date) FROM months AS mn)
    - INTERVAL '12 months'
    AND f.first_month < (SELECT MAX(mx.incremental_date) FROM months AS mx)
  GROUP BY 1, 2, 3, 4
),

retained AS (
  SELECT
    f.type,
    f.code,
    f.role,
    f.first_month AS cohort_month,
    p.incremental_date,
    COUNT(*)      AS retained_users
  FROM presence AS p
  INNER JOIN {{ ref('user_territory_first') }} AS f
    ON
      p.type = f.type
      AND p.code = f.code
      AND p.user_id = f.user_id
      AND p.role = f.role
  WHERE
    f.first_month IN (
      {%- for k in ks %}
        p.incremental_date - INTERVAL '{{ k }} months'{{ ',' if not loop.last }}
      {%- endfor %}
    )
  GROUP BY 1, 2, 3, 4, 5
)

SELECT
  c.type,
  c.code,
  c.role,  -- noqa: RF04
  c.cohort_month,
  m.incremental_date,
  c.cohort_size,
  (
    (EXTRACT(YEAR FROM m.incremental_date) - EXTRACT(YEAR FROM c.cohort_month))
    * 12
    + EXTRACT(MONTH FROM m.incremental_date)
    - EXTRACT(MONTH FROM c.cohort_month)
  )::INT                        AS k,
  COALESCE(r.retained_users, 0) AS retained_users
FROM cohorts AS c
INNER JOIN months AS m
  ON c.cohort_month IN (
    {%- for k in ks %}
      m.incremental_date - INTERVAL '{{ k }} months'{{ ',' if not loop.last }}
    {%- endfor %}
  )
LEFT JOIN retained AS r
  ON
    c.type = r.type
    AND c.code = r.code
    AND c.role = r.role
    AND c.cohort_month = r.cohort_month
    AND m.incremental_date = r.incremental_date
