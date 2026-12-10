-- =============================================================================
-- 0012_drop_user_aom_day — suppression de user_aom_day et user_aomreg_day (~26 Go)
-- =============================================================================
--
-- Seules lectrices : les vues Metabase hebdomadaires mb_aom_weekly_user_activity et
-- mb_aom_weekly_user_retention, remplacées par mb_aom_monthly_user_retention (cohortes
-- mensuelles de territory_cohorts_month). dbt ne supprime ni les tables ni les vues des
-- modèles retirés ; les vues d'abord, elles dépendent des tables.
-- -----------------------------------------------------------------------------

DROP VIEW IF EXISTS app_metabase.mb_aom_weekly_user_activity;
DROP VIEW IF EXISTS app_metabase.mb_aom_weekly_user_retention;
DROP TABLE IF EXISTS zone_aggregated.user_aom_day;
DROP TABLE IF EXISTS zone_aggregated.user_aomreg_day;
