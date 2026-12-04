-- Écarts avec export_partners (incitation RPC validated > 0).
WITH export_rpc AS (
  {% for i in range(3) %}
    SELECT
      e.operator_id,
      e.start_date_filter,
      e.operator_journey_id,
      (e.incentive_rpc_{{ i }}_campaign_id)::int AS campaign_id,
      (e.incentive_rpc_{{ i }}_amount)::numeric  AS amount
    FROM {{ ref('export_partners') }} AS e
    WHERE
      e.incentive_rpc_{{ i }}_status = 'validated'
      AND (e.incentive_rpc_{{ i }}_amount)::numeric > 0
    {% if not loop.last %}UNION ALL{% endif %}
  {% endfor %}
),

export_month AS (
  SELECT
    r.campaign_id,
    r.operator_id,
    EXTRACT(YEAR FROM r.start_date_filter)::int  AS year,
    EXTRACT(MONTH FROM r.start_date_filter)::int AS month, -- noqa: RF04
    COUNT(DISTINCT r.operator_journey_id)        AS incented_journeys,
    SUM(r.amount)::bigint                        AS incentive_amount
  FROM export_rpc AS r
  INNER JOIN {{ ref('policies') }} AS p ON r.campaign_id = p._id
  WHERE p.status IN ('active', 'finished')
  GROUP BY 1, 2, 3, 4
)

SELECT
  COALESCE(a.campaign_id, e.campaign_id) AS campaign_id,
  COALESCE(a.operator_id, e.operator_id) AS operator_id,
  COALESCE(a.year, e.year)               AS year,
  COALESCE(a.month, e.month)             AS month, -- noqa: RF04
  COALESCE(a.incented_journeys, 0)       AS app_incented_journeys,
  COALESCE(e.incented_journeys, 0)       AS export_incented_journeys,
  COALESCE(a.incentive_amount, 0)        AS app_incentive_amount,
  COALESCE(e.incentive_amount, 0)        AS export_incentive_amount
FROM {{ ref('campaigns_by_month') }} AS a
FULL OUTER JOIN export_month AS e
  ON
    a.campaign_id = e.campaign_id
    AND a.operator_id = e.operator_id
    AND a.year = e.year
    AND a.month = e.month
WHERE
  COALESCE(a.incented_journeys, 0) <> COALESCE(e.incented_journeys, 0)
  OR COALESCE(a.incentive_amount, 0) <> COALESCE(e.incentive_amount, 0)
ORDER BY 1, 3, 4, 2
