{#
  Index sur _id = clé du delete+insert. Sans lui, le DELETE incrémental balaie toute la
  table (~32,6 M lignes, ~9,6 Go) à chaque exécution => Seq Scan complet. carpool_v2_id
  reste indexé pour les jointures aval.
#}
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['_id'],
    indexes = [
      { 'columns':['_id'] },
      { 'columns':['carpool_v2_id'] },
    ],
    tags=['trusted', 'incentives', 'daily'],
    pre_hook="""
      {% if is_incremental() %}
      DELETE FROM {{ this }} AS t
      USING (
        SELECT cur._id
        FROM {{ this }} AS cur
        LEFT JOIN (
          SELECT src._id
          FROM {{ source('dlk_import', 'policy_incentives') }} AS src
          WHERE src.datetime >= (SELECT {% if var('start', none) %}'{{ var('start') }}'::timestamptz{% else %}{{ window_start(this, 'datetime', lookback_nb=6, lookback_unit='month') }}{% endif %})
        ) AS s ON cur._id = s._id
        WHERE cur.datetime >= (SELECT {% if var('start', none) %}'{{ var('start') }}'::timestamptz{% else %}{{ window_start(this, 'datetime', lookback_nb=6, lookback_unit='month') }}{% endif %}) AND s._id IS NULL
      ) AS gone
      WHERE t._id = gone._id
      {% endif %}
    """,
) }}

-- Sans date de mise à jour à la source : relit 6 mois (finalize à J+5,
-- recalculs), ne réécrit que les lignes nouvelles ou modifiées. Le pre_hook
-- purge les lignes de la fenêtre disparues de la source
-- (un recalcul crée de nouveaux _id).
WITH incentives AS (
  SELECT pi.*
  FROM {{ source('dlk_import', 'policy_incentives') }} AS pi
  WHERE
    {{ time_filter(
      'pi.datetime', 'datetime', lookback_nb=6, lookback_unit='month'
    ) }}
  {% if is_incremental() %}
    AND NOT EXISTS (
      SELECT 1
      FROM {{ this }} AS t
      WHERE
        t._id = pi._id
        AND t.datetime IS NOT DISTINCT FROM pi.datetime
        AND t.amount IS NOT DISTINCT FROM pi.amount
        AND t.result IS NOT DISTINCT FROM pi.result
        AND t.status IS NOT DISTINCT FROM pi.status
        AND t.state IS NOT DISTINCT FROM pi.state
    )
  {% endif %}
),

ni AS (
  SELECT
    pi._id,
    c2._id AS carpool_v2_id,
    pi.operator_id,
    pi.operator_journey_id
  FROM incentives AS pi
  LEFT JOIN {{ source('dlk_import', 'carpool_v2_carpools') }} AS c2
    ON
      pi.operator_id = c2.operator_id
      AND pi.operator_journey_id = c2.operator_journey_id
  WHERE
    pi.operator_id IS NOT NULL
    AND pi.operator_journey_id IS NOT NULL

  UNION

  -- fallback to Carpool V1 _id
  SELECT
    pi._id,
    c2._id AS carpool_v2_id,
    c2.operator_id,
    c2.operator_journey_id
  FROM incentives AS pi
  LEFT JOIN
    {{ source('dlk_import', 'carpool_carpools') }} AS c1
    ON pi.carpool_id = c1._id
  LEFT JOIN
    {{ source('dlk_import', 'carpool_v2_carpools') }} AS c2
    ON c1.acquisition_id = c2.legacy_id
  WHERE
    pi.carpool_id IS NOT NULL
    AND (pi.operator_id IS NULL OR pi.operator_journey_id IS NULL)
)

SELECT DISTINCT
  pi._id,
  ni.carpool_v2_id,
  pi.datetime,
  ni.operator_id,
  ni.operator_journey_id,
  pi.policy_id       AS campaign_id,
  pp.name            AS campaign_name,
  ccp.siret          AS territory_siret,
  ttg.name           AS territory_name,
  pi.amount,
  pi.result,
  pi.status::VARCHAR AS status,
  pi.state::VARCHAR  AS state

FROM incentives AS pi
INNER JOIN ni ON pi._id = ni._id
LEFT JOIN
  {{ source('dlk_import', 'policy_policies') }} AS pp
  ON pi.policy_id = pp._id
LEFT JOIN
  {{ source('dlk_import', 'territory_territory_group') }} AS ttg
  ON pp.territory_id = ttg._id
LEFT JOIN
  {{ source('dlk_import', 'company_companies') }} AS ccp
  ON ttg.company_id = ccp._id
