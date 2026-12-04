{{ config(
  indexes=[
    { 'columns': ['year', 'month', 'campaign_id', 'operator_id'], 'unique': true }
  ],
  tags=['app_partners', 'daily']
) }}

SELECT
  campaign_id,
  operator_id,
  EXTRACT(YEAR FROM start_date)::int  AS year,
  EXTRACT(MONTH FROM start_date)::int AS month, -- noqa: RF04
  SUM(journeys)::bigint               AS journeys,
  SUM(incented_journeys)::bigint      AS incented_journeys,
  SUM(incentive_amount)::bigint       AS incentive_amount
FROM {{ ref('campaigns_by_day') }}
GROUP BY 1, 2, 3, 4
