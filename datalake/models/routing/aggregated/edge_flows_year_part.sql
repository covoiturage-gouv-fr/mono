{% set bucket = var('routing_bucket', none) %}
{# Les groupes au-delà de routing_buckets viennent d'un passage avec plus de
   groupes : supprimés, sinon edge_flows les recombinerait. #}
{% set bucket_filter = '' if bucket is none else
  'AND (f.bucket = ' ~ (bucket | int)
  ~ ' OR f.bucket >= ' ~ (var('routing_buckets') | int) ~ ')' %}

{{ config(
  materialized='incremental',
  incremental_strategy='append',
  tags=['aggregated'],
  pre_hook="""
    {% if is_incremental() %}
      DELETE FROM {{ this }} AS f
      USING ({{ routing_periods() }}) AS p
      WHERE f.year = p.year AND p.month IS NULL """ ~ bucket_filter ~ """
    {% endif %}
  """,
  post_hook="""
    CREATE UNIQUE INDEX IF NOT EXISTS edge_flows_year_part_uidx
    ON {{ this }} (year, bucket, node_a, node_b)
  """
) }}

-- Carte annuelle de edge_flows, par groupe de paires de cellules
-- (routing_bucket) : un passage ne déplie que les routes de son groupe, pour
-- borner le volume d'une requête sur une année entière. Les groupes étant
-- disjoints, edge_flows recombine exactement : journeys et pairs se somment,
-- top_pair_journeys est le maximum. Sans var routing_bucket, tous les groupes
-- sont calculés d'un coup.
WITH periods AS (
  {{ routing_periods() }}
),

per_pair_month AS (
  {{ edge_pair_flows(
    "o.year IN (SELECT p.year FROM periods AS p WHERE p.month IS NULL)"
    ~ ('' if bucket is none else ' AND ' ~ routing_bucket('o.h3_1', 'o.h3_2') ~ ' = ' ~ (bucket | int))
  ) }}
),

per_pair AS (
  SELECT
    year,
    {{ routing_bucket('cell_a', 'cell_b') }} AS bucket,
    node_a,
    node_b,
    cell_a,
    cell_b,
    sum(journeys)                            AS journeys
  FROM per_pair_month
  GROUP BY year, node_a, node_b, cell_a, cell_b
)

SELECT
  year,
  bucket,
  node_a,
  node_b,
  sum(journeys) AS journeys,
  count(*)      AS pairs,
  max(journeys) AS top_pair_journeys
FROM per_pair
GROUP BY year, bucket, node_a, node_b
