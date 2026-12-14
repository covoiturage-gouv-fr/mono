{#
  Contrôle des trajets au national, par année : publié dans « Données & méthode » seulement.
  Jamais par territoire : un opérateur fait souvent l'essentiel des trajets d'un territoire,
  sa part écartée deviendrait lisible (arbitrage GEN-915).
#}
{{ config(
  materialized='table',
  tags=['exposed', 'observatory', 'fraud']
) }}

SELECT
  year,
  count(DISTINCT month)::int                                             AS months,
  sum(carpools)::bigint                                                  AS carpools,
  sum(carpools_invalid)::bigint                                          AS carpools_invalid,
  round(100.0 * sum(carpools_invalid) / nullif(sum(carpools), 0), 2)     AS invalid_share,
  sum(carpools_fraud)::bigint                                            AS carpools_fraud,
  sum(carpools_anomaly)::bigint                                          AS carpools_anomaly,
  sum(carpools_terms_violation)::bigint                                  AS carpools_terms_violation,
  -- Montants des campagnes RPC en centimes.
  round(coalesce(sum(avoided_incentives), 0) / 100.0)::bigint            AS avoided_incentives_euros
FROM {{ ref('fraud_month_country_from') }}
-- Mois en cours : trajets encore en réception.
WHERE incremental_date < date_trunc('month', current_date)
GROUP BY year
