{{ config(
  indexes=[
    { 'columns': ['campaign_id', 'start_date', 'operator_id'], 'unique': true }
  ],
  tags=['app_partners', 'daily']
) }}

-- Agrégé par trajet d'abord : les incitations héritées de carpool v1 peuvent
-- porter plusieurs lignes (conducteur, passager) pour un même trajet v2.
WITH validated AS (
  SELECT
    campaign_id,
    carpool_v2_id,
    SUM(amount) AS amount
  FROM {{ ref('incentives') }}
  WHERE status = 'validated'
  GROUP BY campaign_id, carpool_v2_id
)

SELECT
  v.campaign_id,
  c.start_datetime_tz::date                      AS start_date,
  c.operator_id,
  COUNT(*)::bigint                               AS journeys,
  (COUNT(*) FILTER (WHERE v.amount > 0))::bigint AS incented_journeys,
  COALESCE(SUM(v.amount), 0)::bigint             AS incentive_amount
FROM validated AS v
INNER JOIN {{ ref('carpools') }} AS c ON v.carpool_v2_id = c._id
WHERE c.valid_acquisition_status
GROUP BY v.campaign_id, c.start_datetime_tz::date, c.operator_id
