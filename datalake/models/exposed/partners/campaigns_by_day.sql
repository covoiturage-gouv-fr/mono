{#
  Statistiques quotidiennes des campagnes servies au tableau de bord partenaires par
  api-datalake. Même définition que l'ancien dashboard_stats.campaigns_by_day (dbt legacy) :
  trajets valides dont l'incitation est validée, par campagne, jour local du départ et
  opérateur.

  Les incitations sont lues par le FDW et non dans zone_trusted.incentives : celle-ci ne
  relit que 3 jours, alors que le finalize valide à J+5 et que les recalculs de campagne
  réécrivent des mois entiers. Chaque exécution recalcule donc les 6 derniers mois entiers
  (ou la fenêtre --vars start/end) ; delete+insert sur start_date remplace les jours recalculés.

  La fenêtre est bornée en jours locaux : l'heure UTC des incitations est élargie d'un jour
  de chaque côté (DOM à UTC-4 / UTC+4), puis les lignes sont recoupées sur start_date pour ne
  jamais réécrire un jour incomplet.
#}
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['start_date'],
    indexes=[
      { 'columns': ['campaign_id', 'start_date', 'operator_id'], 'unique': true },
      { 'columns': ['start_date'] },
    ],
    tags=['exposed', 'partners', 'daily'],
) }}

{% set window_from -%}
  {%- if var('start', none) -%}
    '{{ var("start") }}'::DATE
  {%- elif is_incremental() -%}
    (SELECT coalesce(date_trunc('month', max(start_date)) - INTERVAL '6 months', '2020-01-01')::DATE FROM {{ this }})
  {%- else -%}
    '2020-01-01'::DATE
  {%- endif -%}
{%- endset %}
{# Sans borne haute, 'infinity' : la requête garde la même forme. #}
{% set window_to = "'" ~ var('end', 'infinity') ~ "'::DATE" %}

-- MATERIALIZED : une seule lecture distante de la fenêtre, puis jointure
-- de hachage en local. Sans lui, le planificateur peut paramétrer le scan
-- FDW par trajet (un aller-retour par ligne).
-- Bornes en sous-requêtes : calculées une fois, elles partent au serveur
-- distant en paramètres. Écrites en ligne, date ± interval comparé à un
-- timestamptz est STABLE et postgres_fdw garderait le filtre en local.
WITH incentives AS MATERIALIZED (
  SELECT
    i.policy_id AS campaign_id,
    i.operator_id,
    i.operator_journey_id,
    i.amount
  FROM {{ source('dlk_import', 'policy_incentives') }} AS i
  WHERE
    i.status = 'validated'
    AND i.datetime
    >= (SELECT ({{ window_from }} - INTERVAL '1 day')::TIMESTAMPTZ)
    AND i.datetime
    < (SELECT ({{ window_to }} + INTERVAL '1 day')::TIMESTAMPTZ)
)

SELECT
  i.campaign_id,
  c.start_datetime_tz::DATE                         AS start_date,
  c.operator_id,
  o.operator_name,
  count(DISTINCT c._id)                             AS journeys,
  count(DISTINCT c._id) FILTER (WHERE i.amount > 0) AS incented_journeys,
  coalesce(sum(i.amount), 0)::BIGINT                AS incentive_amount
FROM incentives AS i
INNER JOIN {{ ref('carpools') }} AS c
  ON
    i.operator_id = c.operator_id
    AND i.operator_journey_id = c.operator_journey_id
LEFT JOIN {{ ref('operators') }} AS o ON c.operator_id = o.operator_id
WHERE
  c.valid_acquisition_status
  AND c.start_datetime_tz >= {{ window_from }}
  AND c.start_datetime_tz < {{ window_to }}
GROUP BY 1, 2, 3, 4
