{{ config(
    materialized='table',
    indexes=[
      { 'columns': ['campaign_id', 'year', 'month', 'operator_id'], 'unique': true },
    ],
    tags=['exposed', 'partners', 'daily'],
) }}

-- Nom relu à chaque reconstruction (campaigns_by_day garde celui du calcul).
SELECT
  d.campaign_id,
  d.operator_id,
  o.operator_name,
  extract('year' FROM d.start_date)::int  AS year,
  extract('month' FROM d.start_date)::int AS month,  -- noqa: RF04
  sum(d.journeys)::bigint                 AS journeys,
  sum(d.incented_journeys)::bigint        AS incented_journeys,
  sum(d.incentive_amount)::bigint         AS incentive_amount
FROM {{ ref('campaigns_by_day') }} AS d
LEFT JOIN {{ ref('operators') }} AS o ON d.operator_id = o.operator_id
GROUP BY 1, 2, 3, 4, 5
