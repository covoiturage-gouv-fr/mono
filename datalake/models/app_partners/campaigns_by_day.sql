{{ config(
  indexes=[
    { 'columns': ['campaign_id', 'start_date', 'operator_id'], 'unique': true }
  ],
  tags=['app_partners', 'daily']
) }}

-- Périmètre à la date du trajet = règle territory.get_arr : version
-- (custom_perimeters) si une version couvre la date, sinon sélecteurs courants.
WITH campaigns AS (
  SELECT
    _id                   AS campaign_id,
    territory_id::varchar AS code,
    start_date,
    end_date
  FROM {{ ref('policies') }}
  WHERE status IN ('active', 'finished')
),

latest_perimeters AS (
  SELECT DISTINCT ON (arr)
    arr,
    com,
    epci,
    aom,
    dep,
    reg
  FROM {{ ref('perimeters') }}
  ORDER BY arr ASC, year DESC
),

-- Dépivoté : jointure par hachage sur (type, valeur) plutôt qu'un CASE.
perimeter_keys AS (
  SELECT
    k.selector_type,
    k.selector_value,
    lp.arr
  FROM latest_perimeters AS lp
  CROSS JOIN
    LATERAL (
      VALUES
      ('arr', lp.arr),
      ('com', lp.com),
      ('epci', lp.epci),
      ('aom', lp.aom),
      ('dep', lp.dep),
      ('reg', lp.reg)
    ) AS k (selector_type, selector_value)
  WHERE k.selector_value IS NOT NULL
),

selector_arr AS (
  SELECT DISTINCT
    s.territory_group_id::varchar AS code,
    pk.arr
  FROM {{ source('dlk_import', 'territory_territory_group_selector') }} AS s
  INNER JOIN perimeter_keys AS pk
    ON
      s.selector_type = pk.selector_type
      AND s.selector_value = pk.selector_value
  WHERE s.territory_group_id::varchar IN (SELECT ca.code FROM campaigns AS ca)
),

versions AS (
  SELECT
    code,
    arr,
    valid_from,
    valid_until
  FROM {{ ref('custom_perimeters') }}
  WHERE code IN (SELECT ca.code FROM campaigns AS ca)
),

coverage AS (
  SELECT DISTINCT
    code,
    valid_from,
    valid_until
  FROM versions
),

-- Segments custom_perimeters disjoints : trous entre deux segments consécutifs.
gaps AS (
  SELECT
    g.code,
    g.gap_from,
    g.gap_to
  FROM (
    SELECT
      code,
      LAG(valid_until, 1, '-infinity'::timestamptz)
        OVER (PARTITION BY code ORDER BY valid_from) AS gap_from,
      valid_from                                     AS gap_to
    FROM coverage
    UNION ALL
    SELECT
      code,
      MAX(valid_until)        AS gap_from,
      'infinity'::timestamptz AS gap_to
    FROM coverage
    GROUP BY code
  ) AS g
  WHERE g.gap_from < g.gap_to
  UNION ALL
  SELECT DISTINCT
    code,
    '-infinity'::timestamptz AS gap_from,
    'infinity'::timestamptz  AS gap_to
  FROM campaigns
  WHERE code NOT IN (SELECT cv.code FROM coverage AS cv)
),

territory_arr AS (
  SELECT
    code,
    arr,
    valid_from,
    valid_until
  FROM versions
  UNION ALL
  SELECT
    g.code,
    s.arr,
    g.gap_from AS valid_from,
    g.gap_to   AS valid_until
  FROM gaps AS g
  INNER JOIN selector_arr AS s ON g.code = s.code
),

campaign_arr AS (
  SELECT
    ca.campaign_id,
    ca.start_date,
    ca.end_date,
    ta.arr,
    ta.valid_from,
    ta.valid_until
  FROM campaigns AS ca
  INNER JOIN territory_arr AS ta ON ca.code = ta.code
),

-- Jointure par côté puis UNION, comme filtered_carpools (OR/IN : pas de hash).
campaign_carpools AS (
  {% for side in ['start', 'end'] %}
    SELECT
      ca.campaign_id,
      c._id,
      c.operator_id,
      c.start_datetime_tz::date AS start_date
    FROM {{ ref('carpools') }} AS c
    INNER JOIN campaign_arr AS ca
      ON
        c.{{ side }}_geo_code = ca.arr
        AND c.start_datetime_tz >= ca.valid_from
        AND c.start_datetime_tz < ca.valid_until
    WHERE
      c.valid_acquisition_status = TRUE
      AND c.start_datetime >= ca.start_date
      AND c.start_datetime <= ca.end_date
      AND c.start_datetime <= NOW()
    {% if not loop.last %}UNION{% endif %}
  {% endfor %}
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
