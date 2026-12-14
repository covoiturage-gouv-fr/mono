{{ config(
  materialized='table',
  tags=['trusted', 'geo', 'insee', 'mobpro'],
  indexes=[
    { 'columns': ['home_arr', 'work_arr'], 'unique': true },
    { 'columns': ['work_arr'] },
  ]
) }}

-- Navettes domicile-travail du recensement (fichier détail MOBPRO RP2023,
-- géographie au 01/01/2025), par arrondissement de résidence et de travail,
-- codes ramenés au dernier millésime. Une ligne de la source = un individu
-- pondéré.

WITH evolution AS (
  -- Communes fusionnées ou recodées depuis la géographie du fichier.
  SELECT DISTINCT ON (old_com)
    old_com,
    new_com
  FROM {{ ref('com_evolution') }}
  WHERE year >= 2025 AND old_com <> new_com
  ORDER BY old_com ASC, year DESC
),

individuals AS (
  SELECT
    poids_individu,
    code_commune_travail           AS work_code,
    -- TRANS = 5 : voiture, camion, fourgonnette.
    mode_transport_principal = '5' AS by_car,
    -- Paris, Lyon, Marseille : arrondissement, comme les trajets.
    CASE
      WHEN code_arrondissement_residence = 'ZZZZZ' THEN code_commune_residence
      ELSE code_arrondissement_residence
    END                            AS home_code
  FROM {{ source('raw', 'insee_mobpro_2023') }}
  -- 99999 : travaille en France (pas de commune de travail française sinon).
  WHERE code_commune_travail_frontaliere = '99999'
),

recoded AS (
  SELECT
    i.by_car,
    i.poids_individu,
    coalesce(eh.new_com, i.home_code) AS home_arr,
    coalesce(ew.new_com, i.work_code) AS work_arr
  FROM individuals AS i
  LEFT JOIN evolution AS eh ON i.home_code = eh.old_com
  LEFT JOIN evolution AS ew ON i.work_code = ew.old_com
)

SELECT
  home_arr,
  work_arr,
  round(sum(poids_individu), 1) AS workers,
  round(
    coalesce(sum(poids_individu) FILTER (WHERE by_car), 0), 1
  )                             AS car_workers
FROM recoded
GROUP BY home_arr, work_arr
