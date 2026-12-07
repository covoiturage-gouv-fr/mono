{{ config(
  materialized='table',
  indexes=[
    { 'columns': ['_id'], 'unique': true }
  ],
  tags=['trusted', 'policies', 'daily']
) }}

SELECT
  pp._id,
  pp.name,
  pp.start_date,
  pp.end_date,
  pp.max_amount,
  pp.status::VARCHAR AS status,
  pp.territory_id,
  ttg.name           AS territory_name,
  ccp.siret          AS territory_siret
FROM {{ source('dlk_import', 'policy_policies') }} AS pp
LEFT JOIN
  {{ source('dlk_import', 'territory_territory_group') }} AS ttg
  ON pp.territory_id = ttg._id AND ttg.deleted_at IS NULL
LEFT JOIN
  {{ source('dlk_import', 'company_companies') }} AS ccp
  ON ttg.company_id = ccp._id
WHERE pp.deleted_at IS NULL
