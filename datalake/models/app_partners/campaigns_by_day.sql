{{ config(
  materialized='table',
  indexes=[
    { 'columns': ['campaign_id', 'start_date', 'operator_id'], 'unique': true }
  ],
  tags=['app_partners', 'daily']
) }}

-- Filtres de l'ancien dashboard : trajet valide, > 2 j, incitation validée.
SELECT
  i.campaign_id,
  c.start_datetime_tz::date                         AS start_date,
  c.operator_id,
  COUNT(DISTINCT c._id)                             AS journeys,
  COUNT(DISTINCT c._id) FILTER (WHERE i.amount > 0) AS incented_journeys,
  SUM(i.amount)                                     AS incentive_amount
FROM {{ ref('incentives') }} AS i
INNER JOIN {{ ref('carpools') }} AS c ON i.carpool_v2_id = c._id
WHERE
  i.status = 'validated'
  AND i.campaign_id IS NOT NULL
  AND c.valid_acquisition_status
  AND c.start_datetime >= '2020-01-01'
  AND c.start_datetime < NOW() - interval '2 days'
GROUP BY 1, 2, 3
