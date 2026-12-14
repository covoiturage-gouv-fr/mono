{#
  Actifs résidant dans chaque territoire (recensement INSEE) : tous, ceux qui vont
  travailler en voiture, ceux qui travaillent hors du territoire. Custom : communes du
  dernier millésime, comme la population de /compare (table rebâtie chaque jour).
  AOM régionales exposées en aom avec la règle des trajets (filtered_carpools) : toute
  la région, hors navettes dont domicile et travail sont dans une même AOM.
#}
{{ config(
  materialized='table',
  tags=['exposed', 'observatory', 'insee', 'mobpro'],
  indexes=[
    {'columns': ['type', 'code'], 'unique': true}
  ]
) }}

{% set meshes = [
  ('com', 'arr'),
  ('com', 'com'),
  ('epci', 'epci'),
  ('aom', 'aom'),
  ('dep', 'dep'),
  ('reg', 'reg'),
  ('country', 'country')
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
    p.reg,
    p.country
  FROM {{ ref('perimeters') }} AS p
  INNER JOIN vintage AS v ON p.year = v.year
),

custom_members AS (
  SELECT
    cp.code,
    cp.arr
  FROM {{ ref('observatory_custom_perimeters') }} AS cp
  INNER JOIN vintage AS v ON cp.year = v.year
),

residents AS (
  {% for type, col in meshes %}
    SELECT
      '{{ type }}' AS type,
      h.{{ col }}  AS code,
      c.workers,
      c.car_workers,
      -- Lieu de travail inconnu des périmètres : hors du territoire.
      CASE
        WHEN coalesce(w.{{ col }} <> h.{{ col }}, TRUE) THEN c.workers
        ELSE 0
      END          AS outside_workers
    FROM {{ ref('mobpro') }} AS c
    INNER JOIN latest AS h ON c.home_arr = h.arr
    LEFT JOIN latest AS w ON c.work_arr = w.arr
    WHERE
      h.{{ col }} IS NOT NULL
      {% if col == 'com' %}
        -- Commune de Paris, Lyon, Marseille, en plus de ses arrondissements.
        AND h.com <> h.arr
      {% endif %}
      {% if col == 'aom' %}
        AND h.aom NOT IN (SELECT r.aom FROM {{ ref('aom_region') }} AS r)
      {% endif %}
    UNION ALL
  {% endfor %}
  SELECT
    'aom' AS type,
    r.aom AS code,
    c.workers,
    c.car_workers,
    CASE
      WHEN coalesce(w.reg <> h.reg, TRUE) THEN c.workers
      ELSE 0
    END   AS outside_workers
  FROM {{ ref('mobpro') }} AS c
  INNER JOIN latest AS h ON c.home_arr = h.arr
  INNER JOIN {{ ref('aom_region') }} AS r ON h.reg = r.reg
  LEFT JOIN latest AS w ON c.work_arr = w.arr
  WHERE NOT coalesce(h.aom = w.aom, FALSE)
  UNION ALL
  SELECT
    'custom'                                          AS type,
    h.code,
    c.workers,
    c.car_workers,
    CASE WHEN w.arr IS NULL THEN c.workers ELSE 0 END AS outside_workers
  FROM {{ ref('mobpro') }} AS c
  INNER JOIN custom_members AS h ON c.home_arr = h.arr
  LEFT JOIN custom_members AS w ON c.work_arr = w.arr AND h.code = w.code
)

SELECT
  type,
  code,
  sum(workers)                                                   AS workers,
  sum(car_workers)                                               AS car_workers,
  round(100 * sum(car_workers) / nullif(sum(workers), 0), 1)     AS car_share,
  round(100 * sum(outside_workers) / nullif(sum(workers), 0), 1)
    AS outside_share
FROM residents
GROUP BY type, code
