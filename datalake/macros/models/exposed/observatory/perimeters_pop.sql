{#
  Population de chaque territoire exposé au dernier millésime (pas de série :
  les ratios par habitant de l'observatoire se lisent sur la population actuelle).
  Quirk : Paris, Lyon, Marseille ont une ligne commune qui double leurs
  arrondissements ; elle compte à la maille commune, pas au-dessus.
#}
{% macro perimeters_pop() %}
(
  WITH y AS (
    SELECT max(year) AS year FROM {{ ref('perimeters') }}
  ),

  communes AS (
    SELECT p.* FROM {{ ref('perimeters') }} AS p
    INNER JOIN y ON p.year = y.year
  ),

  with_arr AS (
    SELECT DISTINCT com FROM communes WHERE arr <> com
  ),

  base AS (
    SELECT * FROM communes WHERE arr NOT IN (SELECT com FROM with_arr)
  )

  SELECT 'com' AS type, arr AS code, sum(pop)::int AS pop FROM communes GROUP BY arr
  {% for level in ['epci', 'aom', 'dep', 'reg', 'country'] %}
    UNION ALL
    SELECT '{{ level }}', {{ level }}, sum(pop)::int FROM base
    WHERE {{ level }} IS NOT NULL GROUP BY {{ level }}
  {% endfor %}
  UNION ALL
  SELECT 'custom', cp.code, sum(b.pop)::int
  FROM (
    SELECT DISTINCT cp.code, cp.arr
    FROM {{ ref('custom_perimeters') }} AS cp, y
    WHERE
      cp.valid_from < make_date(y.year + 1, 1, 1)
      AND cp.valid_until > make_date(y.year, 1, 1)
  ) AS cp
  INNER JOIN base AS b ON cp.arr = b.arr
  GROUP BY cp.code
)
{% endmacro %}
