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
    COUNT(*) AS cohort_size
  FROM {{ ref('user_territory_first') }} AS f
  WHERE
    f.type <> 'com'
    AND f.first_month >= (SELECT MIN(incremental_date) FROM months) - INTERVAL '12 months'
    AND f.first_month < (SELECT MAX(incremental_date) FROM months)
  GROUP BY 1, 2, 3, 4
),

retained AS (
  SELECT
    f.type,
    f.code,
    f.role,
    f.first_month AS cohort_month,
    p.incremental_date,
    COUNT(*) AS retained_users
  FROM presence AS p
  INNER JOIN {{ ref('user_territory_first') }} AS f
    ON
      f.type = p.type
      AND f.code = p.code
      AND f.user_id = p.user_id
      AND f.role = p.role
  WHERE
    f.first_month IN (
      {% for k in ks %}
        p.incremental_date - INTERVAL '{{ k }} months'{% if not loop.last %},{% endif %}
      {% endfor %}
    )
  GROUP BY 1, 2, 3, 4, 5
)

SELECT
  c.type,
  c.code,
  c.role,  -- noqa: RF04
  c.cohort_month,
  (
    (EXTRACT(YEAR FROM m.incremental_date) - EXTRACT(YEAR FROM c.cohort_month)) * 12
    + EXTRACT(MONTH FROM m.incremental_date) - EXTRACT(MONTH FROM c.cohort_month)
  )::int AS k,
  m.incremental_date,
  c.cohort_size,
  COALESCE(r.retained_users, 0) AS retained_users
FROM cohorts AS c
INNER JOIN months AS m
  ON c.cohort_month IN (
    {% for k in ks %}
      m.incremental_date - INTERVAL '{{ k }} months'{% if not loop.last %},{% endif %}
    {% endfor %}
  )
LEFT JOIN retained AS r
  ON
    r.type = c.type
    AND r.code = c.code
    AND r.role = c.role
    AND r.cohort_month = c.cohort_month
    AND r.incremental_date = m.incremental_date
