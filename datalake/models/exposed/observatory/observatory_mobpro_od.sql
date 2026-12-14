{#
  Actifs domicile-travail par liaison (recensement INSEE), à chaque maille de od_* :
  liaison non orientée (least / greatest), les deux sens additionnés, intra compris.
  com = arrondissements comme od_*_arr, plus les liaisons de Paris, Lyon, Marseille à la
  commune (plm). Pas de custom. AOM régionales exposées en aom avec la règle des trajets
  (filtered_carpools) : la région de chaque extrémité, hors navettes internes à une AOM.
#}
{{ config(
  materialized='table',
  tags=['exposed', 'observatory', 'insee', 'mobpro'],
  indexes=[
    {'columns': ['type', 'territory_1', 'territory_2'], 'unique': true},
    {'columns': ['type', 'territory_2']}
  ]
) }}

{% set meshes = [
  ('com', 'arr', none),
  ('com', 'com', "('75056', '69123', '13055')"),
  ('epci', 'epci', none),
  ('aom', 'aom', none),
  ('dep', 'dep', none),
  ('reg', 'reg', none)
] %}

WITH vintage AS (
  SELECT max(year) AS year FROM {{ ref('perimeters') }}
),

latest AS (
  SELECT
    p.arr,
    p.com,
    p.epci,
    p.aom,
    p.dep,
    p.reg
  FROM {{ ref('perimeters') }} AS p
  INNER JOIN vintage AS v ON p.year = v.year
),

pairs AS (
  {% for type, col, only in meshes %}
    SELECT
      '{{ type }}'                       AS type,
      least(h.{{ col }}, w.{{ col }})    AS territory_1,
      greatest(h.{{ col }}, w.{{ col }}) AS territory_2,
      c.workers,
      c.car_workers
    FROM {{ ref('mobpro') }} AS c
    INNER JOIN latest AS h ON c.home_arr = h.arr
    INNER JOIN latest AS w ON c.work_arr = w.arr
    WHERE
      h.{{ col }} IS NOT NULL AND w.{{ col }} IS NOT NULL
      {% if only %}
        AND (h.{{ col }} IN {{ only }} OR w.{{ col }} IN {{ only }})
      {% endif %}
      {% if col == 'aom' %}
        AND h.aom NOT IN (SELECT r.aom FROM {{ ref('aom_region') }} AS r)
        AND w.aom NOT IN (SELECT r.aom FROM {{ ref('aom_region') }} AS r)
      {% endif %}
    UNION ALL
  {% endfor %}
  SELECT
    'aom'                    AS type,
    least(rh.aom, rw.aom)    AS territory_1,
    greatest(rh.aom, rw.aom) AS territory_2,
    c.workers,
    c.car_workers
  FROM {{ ref('mobpro') }} AS c
  INNER JOIN latest AS h ON c.home_arr = h.arr
  INNER JOIN latest AS w ON c.work_arr = w.arr
  INNER JOIN {{ ref('aom_region') }} AS rh ON h.reg = rh.reg
  INNER JOIN {{ ref('aom_region') }} AS rw ON w.reg = rw.reg
  WHERE NOT coalesce(h.aom = w.aom, FALSE)
)

SELECT
  type,
  territory_1,
  territory_2,
  sum(workers)     AS workers,
  sum(car_workers) AS car_workers
FROM pairs
GROUP BY type, territory_1, territory_2
