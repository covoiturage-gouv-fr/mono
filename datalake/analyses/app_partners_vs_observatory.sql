-- Écarts avec territory_month_custom_both, mois couverts en entier par la
-- campagne et par une version (repli sélecteurs sans équivalent observatoire).
WITH coverage AS (
  SELECT
    code,
    RANGE_AGG(TSTZRANGE(valid_from, valid_until)) AS validity
  FROM {{ ref('custom_perimeters') }}
  GROUP BY 1
),

campaign_months AS (
  SELECT
    p._id                                  AS campaign_id,
    p.territory_id::varchar                AS code,
    EXTRACT(YEAR FROM m.month_start)::int  AS year,
    EXTRACT(MONTH FROM m.month_start)::int AS month -- noqa: RF04
  FROM {{ ref('policies') }} AS p
  CROSS JOIN
    LATERAL GENERATE_SERIES(
      DATE_TRUNC('month', p.start_date AT TIME ZONE 'Europe/Paris'),
      DATE_TRUNC('month', LEAST(p.end_date, NOW()) AT TIME ZONE 'Europe/Paris'),
      interval '1 month'
    ) AS m (month_start)
  WHERE
    p.status IN ('active', 'finished')
    AND m.month_start AT TIME ZONE 'Europe/Paris' >= p.start_date
    -- end_date est stocké en fin de journée (23:59:59)
    AND (m.month_start + interval '1 month') AT TIME ZONE 'Europe/Paris'
    <= p.end_date + interval '1 second'
    AND EXISTS (
      SELECT 1 FROM coverage AS cv
      WHERE
        cv.code = p.territory_id::varchar
        -- cast implicite (TZ de session), comme dans filtered_carpools
        AND cv.validity
        @> TSTZRANGE(m.month_start, m.month_start + interval '1 month')
    )
),

app AS (
  SELECT
    campaign_id,
    year,
    month, -- noqa: RF04
    SUM(journeys) AS journeys
  FROM {{ ref('campaigns_by_month') }}
  GROUP BY 1, 2, 3
)

SELECT
  cm.campaign_id,
  cm.code,
  cm.year,
  cm.month, -- noqa: RF04
  COALESCE(a.journeys, 0)                           AS app_journeys,
  COALESCE(o.carpools, 0)                           AS observatory_carpools,
  COALESCE(a.journeys, 0) - COALESCE(o.carpools, 0) AS delta
FROM campaign_months AS cm
LEFT JOIN app AS a
  ON cm.campaign_id = a.campaign_id AND cm.year = a.year AND cm.month = a.month
LEFT JOIN {{ ref('territory_month_custom_both') }} AS o
  ON cm.code = o.code AND cm.year = o.year AND cm.month = o.month
WHERE COALESCE(a.journeys, 0) <> COALESCE(o.carpools, 0)
ORDER BY 1, 3, 4
