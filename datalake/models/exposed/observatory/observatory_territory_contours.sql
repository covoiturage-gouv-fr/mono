{{ config(
    materialized='view',
    tags=['exposed', 'observatory', 'perimeters']
) }}

-- Contours des territoires (communes, échelons agrégés et territoires custom),
-- tous millésimes : l'API ne lit que la zone exposée.

SELECT
  year,
  type,
  code,
  geom
FROM {{ ref('perimeters_agg') }}
UNION ALL
SELECT
  year,
  type,
  code,
  geom
FROM {{ ref('custom_perimeters_agg') }}
