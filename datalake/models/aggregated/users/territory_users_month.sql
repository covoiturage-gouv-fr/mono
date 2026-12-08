{#
  Indicateurs usager par territoire, rôle et mois (vue Comportements).
  - new_users : primo national, même règle que is_new_driver de filtered_carpools (l'usager
    roule sur le territoire le jour de son tout premier trajet) ; any = premier trajet tous
    rôles confondus.
  - new_territory_users : premier mois sur ce territoire (user_territory_first).
  - régulier : au moins 4 jours actifs dans le mois.
  - carpools : trajets des usagers sur le territoire ; en any, un trajet compte une fois par
    rôle (participations).
  - ancienneté : mois écoulés depuis le premier mois sur le territoire.
#}
{{
  config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['type', 'code', 'role', 'incremental_date'],
    indexes=[
      { 'columns': ['type', 'code', 'role', 'incremental_date'], 'unique': true }
    ],
    tags=['aggregated', 'users', 'month', 'daily']
  )
}}

WITH presence AS (
  SELECT * FROM {{ ref('user_territory_presence') }}
),

enriched AS (
  SELECT
    p.type,
    p.code,
    p.role,
    p.incremental_date,
    p.carpools,
    active_days_mask_count(p.active_days) AS days,
    f.first_month = p.incremental_date AS is_new_territory,
    COALESCE(
      p.active_days & (1 << (EXTRACT(DAY FROM nat.first_date)::int - 1)) <> 0
      AND DATE_TRUNC('month', nat.first_date)::date = p.incremental_date,
      FALSE
    ) AS is_new,
    (
      (EXTRACT(YEAR FROM p.incremental_date) - EXTRACT(YEAR FROM f.first_month)) * 12
      + EXTRACT(MONTH FROM p.incremental_date) - EXTRACT(MONTH FROM f.first_month)
    )::int AS seniority_months
  FROM presence AS p
  LEFT JOIN {{ ref('user_territory_first') }} AS f
    ON
      f.type = p.type
      AND f.code = p.code
      AND f.user_id = p.user_id
      AND f.role = p.role
  LEFT JOIN {{ ref('users') }} AS usr ON usr.user_id = p.user_id
  CROSS JOIN LATERAL (
    SELECT CASE p.role
      WHEN 'driver' THEN usr.first_date_driver
      WHEN 'passenger' THEN usr.first_date_passenger
      ELSE LEAST(usr.first_date_driver, usr.first_date_passenger)
    END AS first_date
  ) AS nat
)

SELECT
  type,
  code,
  role,  -- noqa: RF04
  {{ incremental_columns('incremental_date', 'month') }},
  COUNT(*) AS active_users,
  COUNT(*) FILTER (WHERE is_new) AS new_users,
  COUNT(*) FILTER (WHERE is_new_territory) AS new_territory_users,
  COUNT(*) FILTER (WHERE days >= 4) AS regular_users,
  SUM(carpools)::bigint AS carpools,
  COALESCE(SUM(carpools) FILTER (WHERE days >= 4), 0)::bigint AS regular_carpools,
  PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY carpools) AS carpools_q1,
  PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY carpools) AS carpools_median,
  PERCENTILE_DISC(0.75) WITHIN GROUP (ORDER BY carpools) AS carpools_q3,
  PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY seniority_months) AS seniority_median_months,
  COUNT(*) FILTER (WHERE seniority_months < 3) AS seniority_lt_3m,
  COUNT(*) FILTER (WHERE seniority_months >= 3 AND seniority_months < 6) AS seniority_3_6m,
  COUNT(*) FILTER (WHERE seniority_months >= 6 AND seniority_months < 12) AS seniority_6_12m,
  COUNT(*) FILTER (WHERE seniority_months >= 12 AND seniority_months < 24) AS seniority_12_24m,
  COUNT(*) FILTER (WHERE seniority_months >= 24) AS seniority_24m_plus
FROM enriched
GROUP BY 1, 2, 3, {{ group_by_grain('month', 4) }}
