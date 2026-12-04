{{ config(
  indexes=[
    { 'columns': ['campaign_id', 'start_date', 'operator_id'], 'unique': true }
  ],
  tags=['app_partners', 'daily']
) }}

-- Base = territory_*_custom_both du territoire, bornée à la campagne.
WITH territory_carpools AS (
  {{ filtered_carpools('custom', with_new_users=false) }}
),

campaign_carpools AS (
  SELECT
    p._id                     AS campaign_id,
    tc._id,
    tc.operator_id,
    tc.carpool_datetime::date AS start_date
  FROM territory_carpools AS tc
  INNER JOIN {{ ref('policies') }} AS p
    ON COALESCE(tc.start_code, tc.end_code) = p.territory_id::varchar
  INNER JOIN {{ ref('carpools') }} AS c ON tc._id = c._id
  WHERE
    p.status IN ('active', 'finished')
    AND c.start_datetime >= p.start_date
    AND c.start_datetime <= p.end_date
),

validated AS (
  SELECT
    carpool_v2_id,
    campaign_id,
    SUM(amount) AS amount
  FROM {{ ref('incentives') }}
  WHERE status = 'validated'
  GROUP BY carpool_v2_id, campaign_id
)

SELECT
  cc.campaign_id,
  cc.start_date,
  cc.operator_id,
  COUNT(*)                             AS journeys,
  COUNT(*) FILTER (WHERE v.amount > 0) AS incented_journeys,
  COALESCE(SUM(v.amount), 0)::bigint   AS incentive_amount
FROM campaign_carpools AS cc
LEFT JOIN validated AS v
  ON cc._id = v.carpool_v2_id AND cc.campaign_id = v.campaign_id
GROUP BY cc.campaign_id, cc.start_date, cc.operator_id
