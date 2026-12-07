{{
  config(
    materialized='table',
    indexes=[
      { 'columns': ['user_id'], 'unique': true }
    ],
    tags=['aggregated', 'users', 'daily']
  )
}}

{# Jour du premier / dernier bit à 1 du masque :
   le texte de bit(32) commence par le bit 31. #}
WITH days AS (
  SELECT
    user_id,
    role,
    start_arr,
    incremental_date
    + position('1' IN reverse(active_days::bit(32)::text))
    - 1                                           AS first_date,
    incremental_date
    + 32
    - position('1' IN active_days::bit(32)::text) AS last_date
  FROM {{ ref('user_od_month') }}
),

first_geo AS (
  SELECT DISTINCT ON (user_id, role)
    user_id,
    role,
    start_arr AS geo_code
  FROM days
  ORDER BY user_id ASC, role ASC, first_date ASC
)

SELECT
  agg.user_id,
  d_geo.geo_code
    AS first_geo_code_driver,
  p_geo.geo_code
    AS first_geo_code_passenger,
  min(agg.first_date) FILTER (WHERE agg.role = 'driver')
    AS first_date_driver,
  min(agg.first_date) FILTER (WHERE agg.role = 'passenger')
    AS first_date_passenger,
  max(agg.last_date) FILTER (WHERE agg.role = 'driver')
    AS last_date_driver,
  max(agg.last_date) FILTER (WHERE agg.role = 'passenger')
    AS last_date_passenger,
  max(agg.last_date)
    AS updated_at
FROM days AS agg
LEFT JOIN
  first_geo AS d_geo
  ON agg.user_id = d_geo.user_id AND d_geo.role = 'driver'
LEFT JOIN
  first_geo AS p_geo
  ON agg.user_id = p_geo.user_id AND p_geo.role = 'passenger'
GROUP BY agg.user_id, d_geo.geo_code, p_geo.geo_code
