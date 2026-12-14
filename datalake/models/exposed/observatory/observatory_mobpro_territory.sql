{#
  Actifs résidant dans chaque territoire (recensement INSEE) : tous, ceux qui vont
  travailler en voiture, ceux qui travaillent hors du territoire. Pas d'aomreg ni de custom.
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
    {% if not loop.last %}UNION ALL{% endif %}
  {% endfor %}
)

SELECT
  type,
  code,
  sum(workers)                                               AS workers,
  sum(car_workers)                                           AS car_workers,
  round(100 * sum(car_workers) / nullif(sum(workers), 0), 1) AS car_share,
  round(100 * sum(outside_workers) / nullif(sum(workers), 0), 1)
    AS outside_share
FROM residents
GROUP BY type, code
