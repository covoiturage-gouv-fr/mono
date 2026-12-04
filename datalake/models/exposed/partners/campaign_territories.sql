{#
  Rattachement campagne -> territoire, pour cloisonner les statistiques
  d'un appelant territoire.
#}
{{ config(
    materialized='table',
    indexes=[
      { 'columns': ['campaign_id'], 'unique': true },
    ],
    tags=['exposed', 'partners', 'daily'],
) }}

SELECT
  _id AS campaign_id,
  territory_id
FROM {{ source('dlk_import', 'policy_policies') }}
WHERE deleted_at IS NULL
