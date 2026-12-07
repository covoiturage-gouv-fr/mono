{{ config(
  materialized='incremental',
  incremental_strategy='append',
  tags=['aggregated'],
  pre_hook="""
    {% if is_incremental() %}
      DELETE FROM {{ this }} AS f
      USING ({{ routing_periods() }}) AS p
      WHERE f.year = p.year AND f.month IS NOT DISTINCT FROM p.month
    {% endif %}
  """,
  post_hook="""
    CREATE UNIQUE INDEX IF NOT EXISTS edge_flows_period_edge_uidx
    ON {{ this }} (year, month, node_a, node_b) NULLS NOT DISTINCT
  """
) }}

-- Flux par tronçon de route et par période (direction both) : chaque flux
-- entre cellules H3 z8 est reporté sur les tronçons de sa route coupée
-- (route_trim). Un tronçon = deux nœuds OSM consécutifs ; les deux sens d'une
-- même voie sont additionnés sous node_a < node_b. pairs et top_pair_journeys
-- (paires de cellules non orientées) servent au seuil d'anonymisation.
-- Périodes : routing_periods() (month NULL = année complète). Un passage
-- remplace les périodes de sa fenêtre et garde les autres. Les mois sont
-- calculés ici ; les années recombinent edge_flows_year_part, à construire
-- avant pour chaque groupe de paires. Géométrie : edge_geom.
WITH periods AS (
  {{ routing_periods() }}
),

per_pair_month AS (
  {{ edge_pair_flows(
    "EXISTS (SELECT 1 FROM periods AS p WHERE p.year = o.year AND p.month = o.month)"
  ) }}
),

months AS (
  SELECT
    year,
    month,
    node_a,
    node_b,
    sum(journeys) AS journeys,
    count(*)      AS pairs,
    max(journeys) AS top_pair_journeys
  FROM per_pair_month
  GROUP BY year, month, node_a, node_b
),

years AS (
  SELECT
    y.year,
    NULL::int                AS month,  -- noqa: RF04
    y.node_a,
    y.node_b,
    sum(y.journeys)          AS journeys,
    sum(y.pairs)::bigint     AS pairs,
    max(y.top_pair_journeys) AS top_pair_journeys
  FROM {{ ref('edge_flows_year_part') }} AS y
  INNER JOIN periods AS p ON y.year = p.year AND p.month IS NULL
  GROUP BY y.year, y.node_a, y.node_b
)

SELECT * FROM months
UNION ALL
SELECT * FROM years
