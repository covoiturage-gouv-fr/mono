-- =============================================================================
-- 0010_drop_user_od_day — suppression de zone_aggregated.user_od_day (~69 Go)
-- =============================================================================
--
-- Remplacée par user_od_month (trajets et masque des jours actifs par usager, rôle,
-- paire d'arrondissements et mois), dont users dépend désormais. Plus aucun modèle ne
-- la lit et dbt ne supprime pas les tables des modèles retirés.
-- -----------------------------------------------------------------------------

DROP TABLE IF EXISTS zone_aggregated.user_od_day;
