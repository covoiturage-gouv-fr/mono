{#
  user_presence sur les types de territoire de l'observatoire (direction both), pour la seule
  fenêtre de calcul : mois courant et précédent, ou [start, end) en backfill. Une ligne par
  (type, code, user_id, role, incremental_date), rôles driver, passenger et any (trajets
  sommés, masques des jours actifs fusionnés). Lue par user_territory_first,
  territory_users_month et territory_cohorts_month : la projection n'est calculée qu'une fois.
  com = arr + plm, comme territory_*_com_*. aomreg garde son type (exposé en aom).
#}
{{
  config(
    materialized='table',
    indexes=[
      { 'columns': ['type', 'code', 'user_id', 'role', 'incremental_date'], 'unique': true }
    ],
    tags=['aggregated', 'users', 'month', 'daily']
  )
}}

{% if var('start', none) %}
  {% set window = time_filter('u.incremental_date', type='timestamp') %}
{% else %}
  {% set window %}
    u.incremental_date >= (SELECT MAX(incremental_date) FROM {{ ref('user_od_month') }}) - INTERVAL '1 month'
  {% endset %}
{% endif %}

{% set perims = [
  ('com', 'arr'),
  ('com', 'plm'),
  ('epci', 'epci'),
  ('aom', 'aom'),
  ('aomreg', 'aomreg'),
  ('dep', 'dep'),
  ('reg', 'reg'),
  ('country', 'country'),
  ('custom', 'custom')
] %}

WITH by_role AS (
  {% for type, perim in perims %}
    SELECT
      '{{ type }}'::text AS type,
      p.*
    FROM ({{ user_presence(perim, 'both', window) }}) AS p
    {% if not loop.last %}UNION ALL{% endif %}
  {% endfor %}
)

SELECT
  type,
  code,
  user_id,
  role,  -- noqa: RF04
  incremental_date,
  carpools,
  active_days
FROM by_role
UNION ALL
SELECT
  type,
  code,
  user_id,
  'any'                 AS role,  -- noqa: RF04
  incremental_date,
  SUM(carpools)::bigint AS carpools,
  BIT_OR(active_days)   AS active_days
FROM by_role
GROUP BY 1, 2, 3, 5
