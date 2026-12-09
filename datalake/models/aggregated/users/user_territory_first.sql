{#
  Premier mois de chaque usager sur chaque territoire, par rôle (driver, passenger, any).
  Append par anti-jointure : seuls les couples usager × territoire absents sont insérés, la
  fenêtre de user_territory_presence ne réécrit jamais un premier mois déjà connu.
  Quirks :
  - ne contient que ce que les fenêtres successives lui ont apporté : remplissage initial
    et reconstruction par backfill-batch mensuel depuis le début, dans l'ordre chronologique
    (table vidée avant), sinon un premier mois est fixé trop tard ;
  - un trajet invalidé après coup ne déplace pas le premier mois.
#}
{{
  config(
    materialized='incremental',
    incremental_strategy='append',
    indexes=[
      { 'columns': ['type', 'code', 'user_id', 'role'], 'unique': true },
      { 'columns': ['first_month'] }
    ],
    tags=['aggregated', 'users', 'month', 'daily']
  )
}}

SELECT
  p.type,
  p.code,
  p.user_id,
  p.role,  -- noqa: RF04
  MIN(p.incremental_date) AS first_month
FROM {{ ref('user_territory_presence') }} AS p
{% if is_incremental() %}
  WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} AS t
    WHERE
      t.type = p.type
      AND t.code = p.code
      AND t.user_id = p.user_id
      AND t.role = p.role
  )
{% endif %}
GROUP BY p.type, p.code, p.user_id, p.role
