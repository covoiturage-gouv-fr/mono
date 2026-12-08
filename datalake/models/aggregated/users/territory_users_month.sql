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

joined AS (
  SELECT
    p.type,
    p.code,
    p.role,
    p.incremental_date,
    p.carpools,
    p.active_days,
    f.first_month,
    CASE p.role
      WHEN 'driver' THEN usr.first_date_driver
      WHEN 'passenger' THEN usr.first_date_passenger
      ELSE least(usr.first_date_driver, usr.first_date_passenger)
    END AS first_date
  FROM presence AS p
  LEFT JOIN {{ ref('user_territory_first') }} AS f
    ON
      p.type = f.type
      AND p.code = f.code
      AND p.user_id = f.user_id
      AND p.role = f.role
  LEFT JOIN {{ ref('users') }} AS usr ON p.user_id = usr.user_id
),

enriched AS (
  SELECT
    j.type,
    j.code,
    j.role,
    j.incremental_date,
    j.carpools,
    active_days_mask_count(j.active_days) AS active_day_count,
    j.first_month = j.incremental_date    AS is_new_territory,
    coalesce(
      j.active_days & (1 << (extract(DAY FROM j.first_date)::int - 1)) <> 0
      AND date_trunc('month', j.first_date)::date = j.incremental_date,
      FALSE
    )                                     AS is_new,
    (
      (extract(YEAR FROM j.incremental_date) - extract(YEAR FROM j.first_month))
      * 12
      + extract(MONTH FROM j.incremental_date)
      - extract(MONTH FROM j.first_month)
    )::int                                AS seniority_months
  FROM joined AS j
)

SELECT
  type,
  code,
  role,  -- noqa: RF04
  {{ incremental_columns('incremental_date', 'month') }},
  count(*)
    AS active_users,
  count(*) FILTER (WHERE is_new)
    AS new_users,
  count(*) FILTER (WHERE is_new_territory)
    AS new_territory_users,
  count(*) FILTER (WHERE active_day_count >= 4)
    AS regular_users,
  sum(carpools)::bigint
    AS carpools,
  coalesce(sum(carpools) FILTER (WHERE active_day_count >= 4), 0)::bigint
    AS regular_carpools,
  percentile_disc(0.25) WITHIN GROUP (ORDER BY carpools)
    AS carpools_q1,
  percentile_disc(0.5) WITHIN GROUP (ORDER BY carpools)
    AS carpools_median,
  percentile_disc(0.75) WITHIN GROUP (ORDER BY carpools)
    AS carpools_q3,
  percentile_disc(0.5) WITHIN GROUP (ORDER BY seniority_months)
    AS seniority_median_months,
  count(*) FILTER (WHERE seniority_months < 3)
    AS seniority_lt_3m,
  count(*) FILTER (WHERE seniority_months >= 3 AND seniority_months < 6)
    AS seniority_3_6m,
  count(*) FILTER (WHERE seniority_months >= 6 AND seniority_months < 12)
    AS seniority_6_12m,
  count(*) FILTER (WHERE seniority_months >= 12 AND seniority_months < 24)
    AS seniority_12_24m,
  count(*) FILTER (WHERE seniority_months >= 24)
    AS seniority_24m_plus
FROM enriched
GROUP BY 1, 2, 3, {{ group_by_grain('month', 4) }}
