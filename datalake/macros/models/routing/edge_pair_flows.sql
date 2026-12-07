{# Trajets par mois, tronçon (node_a < node_b, sens cumulés) et paire de cellules
   non orientée (cell_a < cell_b), pour les lignes o de h3_od_month retenues par
   where. Les routes ne sont découpées en tronçons qu'au mois. #}
{% macro edge_pair_flows(where) %}
  SELECT
    od.year,
    od.month,
    least(e.node_from, e.node_to)    AS node_a,
    greatest(e.node_from, e.node_to) AS node_b,
    od.cell_a,
    od.cell_b,
    sum(od.journeys)                 AS journeys
  FROM (
    SELECT
      o.year,
      o.month,
      o.h3_1,
      o.h3_2,
      least(o.h3_1, o.h3_2)    AS cell_a,
      greatest(o.h3_1, o.h3_2) AS cell_b,
      sum(o.journeys)          AS journeys
    FROM {{ ref('h3_od_month') }} AS o
    WHERE {{ where }}
    GROUP BY o.year, o.month, o.h3_1, o.h3_2
  ) AS od
  INNER JOIN {{ ref('route_trim') }} AS t
    ON
      t.dataset = '{{ var("osrm_dataset") }}'
      AND od.h3_1 = t.h3_1 AND od.h3_2 = t.h3_2
  INNER JOIN {{ source('raw', 'osrm_route') }} AS r
    ON
      t.dataset = r.dataset
      AND t.lng_1 = r.lng_1 AND t.lat_1 = r.lat_1
      AND t.lng_2 = r.lng_2 AND t.lat_2 = r.lat_2
  CROSS JOIN
    LATERAL (
      SELECT
        n.node_id                             AS node_from,
        lead(n.node_id) OVER (ORDER BY n.idx) AS node_to
      FROM
        unnest(r.nodes[t.first_idx:t.last_idx]) WITH ORDINALITY
          AS n (node_id, idx)
    ) AS e
  WHERE e.node_to IS NOT NULL
  GROUP BY od.year, od.month, 3, 4, od.cell_a, od.cell_b
{% endmacro %}

{# Groupe (0 … n-1) d'une paire de cellules non orientée : les groupes sont
   disjoints, l'année se calcule groupe par groupe (edge_flows_year_part).
   Masque de signe plutôt que abs : abs(-2^31) déborde. #}
{% macro routing_bucket(h3_1, h3_2) %}
  (hashtext(least({{ h3_1 }}, {{ h3_2 }})::text || greatest({{ h3_1 }}, {{ h3_2 }})::text) & 2147483647) % {{ var('routing_buckets') | int }}
{% endmacro %}
