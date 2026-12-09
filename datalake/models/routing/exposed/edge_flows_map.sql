{% set classes = var('edge_flows_classes') | map('int') | list %}
{# Seuil d'anonymisation : une var mal tapée vaudrait 0 et publierait tout. #}
{% set ordered = classes | sort | unique | list %}
{% set min_pairs = var('edge_flows_min_pairs') | int %}
{% if not classes or classes[0] < 1 or classes != ordered or min_pairs < 1 %}
  {{ exceptions.raise_compiler_error(
    "edge_flows_classes : entiers >= 1 strictement croissants ; edge_flows_min_pairs >= 1"
  ) }}
{% endif %}

{{ config(
  materialized='incremental',
  incremental_strategy='append',
  tags=['exposed'],
  pre_hook="""
    {% if is_incremental() %}
      DELETE FROM {{ this }} AS f
      USING ({{ routing_periods() }}) AS p
      WHERE f.year = p.year AND f.month IS NOT DISTINCT FROM p.month
    {% endif %}
  """,
  post_hook=[
    "CREATE INDEX IF NOT EXISTS edge_flows_map_geom_idx ON {{ this }} USING gist (geom)",
    "CREATE INDEX IF NOT EXISTS edge_flows_map_period_idx ON {{ this }} (year, month, flow_class)",
  ]
) }}

-- Carte publiée des flux par tronçon, prête pour les tuiles vectorielles
-- d'api-datalake : seuls les tronçons d'au moins edge_flows_classes[0] trajets
-- et edge_flows_min_pairs paires de cellules (anonymisation), classés selon
-- edge_flows_classes. Les tronçons contigus d'une même classe sont fusionnés
-- (environ 3,5 millions de tronçons par mois sinon), par carré de 0,5° pour
-- borner chaque fusion, puis simplifiés à 30 m en Web Mercator (EPSG:3857, le
-- système des tuiles). Mêmes périodes que edge_flows (routing_periods).
WITH periods AS (
  {{ routing_periods() }}
),

edges AS (
  SELECT
    f.year,
    f.month,
    g.geom,
    CASE
      {% for bound in classes | reverse %}
        {% set n = classes | length - loop.index0 %}
        WHEN f.journeys >= {{ bound | int }} THEN {{ n }}
      {% endfor %}
    END AS flow_class
  FROM {{ ref('edge_flows') }} AS f
  INNER JOIN periods AS p
    ON f.year = p.year AND f.month IS NOT DISTINCT FROM p.month
  INNER JOIN {{ ref('edge_geom') }} AS g
    ON f.node_a = g.node_a AND f.node_b = g.node_b
  WHERE
    f.journeys >= {{ classes[0] | int }}
    AND f.pairs >= {{ min_pairs }}
),

merged AS (
  SELECT
    year,
    month,
    flow_class,
    (st_dump(st_linemerge(st_collect(geom)))).geom AS geom
  FROM edges
  GROUP BY
    year,
    month,
    flow_class,
    floor(st_x(st_startpoint(geom)) * 2),
    floor(st_y(st_startpoint(geom)) * 2)
)

SELECT
  year,
  month,
  flow_class,
  st_simplify(st_transform(geom, 3857), 30) AS geom
FROM merged
