# Datalake

Système de transformation et d'exposition des données de covoiturage du RPC.
Remplace les projet legacy `sqlmesh/` et `dbt/`. Ingère les données brutes de l'API (trajets, opérateurs, fraude, CEE), les enrichit géographiquement, les agrège à plusieurs grains temporels et géographiques, et les expose pour les dashboards publics et les exports open data.

**Stack :** dbt-core + dbt-postgres · Python 3.13 + uv · DuckDB (ETL) · PostgreSQL 17 · boto3 (S3) · Elementary (qualité données)

---

## Architecture — 4 zones en médaillon

```
┌─────────────────────────────────────────────────────────────────────────┐
│  SOURCES EXTERNES                                                       │
│  ┌────────────────┐  ┌──────────────────┐  ┌───────────────────────┐    │
│  │  API interne   │  │  IGN / CEREMA    │  │  data.gouv.fr / INSEE │    │
│  │  (carpool_v2,  │  │  (GeoPackage     │  │  (campagnes, aires,   │    │
│  │  cee, policy,  │  │  communes, EPCIs,│  │  mouvements communes) │    │
│  │  fraudcheck…)  │  │  depts, régions) │  │                       │    │
│  └───────┬────────┘  └───────┬──────────┘  └──────────┬────────────┘    │
└──────────┼───────────────────┼────────────────────────┼─────────────────┘
           │ postgres_fdw      │ mirror → notre S3      │ mirror → notre S3
           │ (dlk_import)      │ seed_raw.json (lock)   │ seed_raw.json (lock)
           │                   │ ogr2ogr / COPY → PG    │ ogr2ogr / COPY → PG
           │                   └────────────┬───────────┘
           │                                ▼
           │             ┌────────────────────────────────────────────────┐
           │             │  ZONE RAW  (zone_raw)                          │
           │             │  Sources géo / open-data, telles quelles       │
           │             │  communes · EPCIs · depts · régions ·          │
           │             │  aires · campagnes · mouvements communes       │
           │             └──────────────────┬─────────────────────────────┘
           │  carpool_v1/v2 · cee ·         │ dbt run --select trusted.*
           │  policy · fraudcheck ·         │
           │  anomaly · operator ·          │
           │  company · territory           │
           ▼                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ZONE TRUSTED  (zone_trusted)  — 8 modèles                              │
│  Nettoyage, enrichissement géographique, dédoublonnage                  │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │  carpools  (incrémental, lookback 3 jours)                      │    │
│  │  • Jointures: status + correction_geo + fraude + anomalie       │    │
│  │  • Enrichit : timezone, H3 z8/z9, hash driver/passager          │    │
│  │  • Incentive: incentives opérateur + campagnes                  │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│  perimeters · perimeters_agg · incentives · operator_incentives         │
│  cee · com_evolution · carpools_geo_correction                          │
└───────────────────────────────┬─────────────────────────────────────────┘
                                │  dbt run --select aggregated.*
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ZONE AGGREGATED  (zone_aggregated)  — 551 modèles générés par macros   │
│                                                                         │
│  Grains temporels : day · month · quarter · semester · year             │
│  Périmètres géo   : arr · com · plm · epci · aom · dep · reg · pays     │
│  Directions       : from (départ) · to (arrivée) · both (les deux)      │
│                                                                         │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  OD (Origin-Destination) · 45 modèles                          │     │
│  │  Clés : start_code, end_code, grain temporel                   │     │
│  │  Métriques :                                                   │     │
│  │  • Volumes      carpools, trips, unique_drivers/passengers     │     │
│  │  • Nouveaux     carpools/count new_drivers, new_passengers     │     │
│  │  • Financier    driver_revenue, passenger_contribution         │     │
│  │  • Géo          distance, duration                             │     │
│  │  •Incitations:                                                 │     │
│  │    • Opérateurs   oi_collectivite/operator/other + amounts     │     │
│  │    • RPC          ci_collectivite (campagnes), amounts/results │     │
│  │  • Distrib.     hours_distribution[24h], oc_distribution[A/B/C]│     │
│  └────────────────────────────────────────────────────────────────┘     │
│                                                                         │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  Fraud · 141 modèles  (fraud_<grain>_<perim>_<direction>)      │     │
│  │  Clés : operator_id, operator_name, code géo, grain temporel   │     │
│  │  Métriques :                                                   │     │
│  │  • carpools           total tous statuts                       │     │
│  │  • carpools_valid     acquisition OK                           │     │
│  │  • carpools_invalid   acquisition KO                           │     │
│  │  • carpools_fraud     label fraude = 'failed'                  │     │
│  │  • carpools_anomaly   label anomalie = 'failed'                │     │
│  │  • carpools_terms_violation  erreur CGU                        │     │
│  └────────────────────────────────────────────────────────────────┘     │
│                                                                         │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  Territory · 141 modèles  (territory_<grain>_<perim>_<dir>)    │     │
│  │  Clés : code géo (start ou end selon direction), grain         │     │
│  │  Métriques : même base que OD, plus :                          │     │
│  │  • intra_carpools     trajets dont départ = arrivée            │     │
│  │  • passenger_over_18, passenger_seats                          │     │
│  │  • dist_distribution  répartition en 17 tranches (0-5 km … 80+)│     │
│  │  (sans ventilation start/end — vue d'un territoire donné)      │     │
│  └────────────────────────────────────────────────────────────────┘     │
│                                                                         │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  Operators · 138 modèles  (operators_<grain>_<perim>_<dir>)    │     │
│  │  Clés : operator_id, operator_name, code géo, grain            │     │
│  │  Métriques : identiques à Territory (même macro)               │     │
│  │  → même colonnes mais ventilées par opérateur                  │     │
│  └────────────────────────────────────────────────────────────────┘     │
│                                                                         │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  Incited carpools · 10 modèles                                 │     │
│  │  incited_carpools_month_<perim>_both (com via arr + plm,       │     │
│  │  epci, aom, aomreg, dep, reg, country, custom)                 │     │
│  │  compteurs de trajets incités, lus par mb_territory_monthly_   │     │
│  │  carpools et incentive_* (groupes disjoints « qui finance »)   │     │
│  └────────────────────────────────────────────────────────────────┘     │
│                                                                         │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  Users · 13 modèles                                            │     │
│  │  users              user_id · 1re/dernière date conducteur     │     │
│  │                     et passager · geo_code de 1re activité     │     │
│  │  user_od_month      trajets par user/rôle/paire d'arr. et mois │     │
│  │                     + masque des jours actifs (user_presence)  │     │
│  │  user_territory_presence  présence par territoire (types       │     │
│  │                     observatoire), fenêtre de calcul seule     │     │
│  │  user_territory_first  1er mois par user/territoire/rôle       │     │
│  │  territory_users_month  actifs, primo, réguliers (≥ 4 jours),  │     │
│  │                     trajets/usager, ancienneté par territoire  │     │
│  │  territory_cohorts_month  cohortes territoriales, retenus      │     │
│  │                     à M+1…M+12                                 │     │
│  │  user_<aom|aomreg>_<day|month>  carpools par user/rôle/        │     │
│  │                     territoire (grain day ou month)            │     │
│  │  user_arr_month     présence mensuelle par arrondissement      │     │
│  │                     et côté du trajet (unique_* grains longs)  │     │
│  │  user_<aom|aomreg>_acquisition_month  nouveaux/actifs          │     │
│  │                     mensuels (role-agnostique via role='any')  │     │
│  │  user_<aom|aomreg>_carpools_distribution_month  quartiles      │     │
│  │                     du nb de trajets/mois par user, par rôle   │     │
│  └────────────────────────────────────────────────────────────────┘     │
└───────────────────────────────┬─────────────────────────────────────────┘
                                │  dbt run --select exposed.*
                                ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  ZONE EXPOSED  (zone_exposed)  — 24 modèles                             │
│                                                                         │
│  Observatory · 22 modèles  (4 grains : mois/trimestre/semestre/année)   │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  od_*          flux OD entre territoires                       │     │
│  │                journeys, passengers, distance, duration        │     │
│  │                + libellés et coordonnées centroïdes (lng/lat)  │     │
│  └────────────────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  occupation_*  taux d'occupation par territoire                │     │
│  │                journeys, trips, has_incentive, occupation_rate │     │
│  │                + pop (dernier millésime, perimeters_pop)       │     │
│  │                + géométrie GeoJSON du périmètre                │     │
│  └────────────────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  incentive_*   répartition des incitations par territoire      │     │
│  │                collectivite, operateur, autres, no_incentive   │     │
│  └────────────────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  distribution_*  distributions horaires et kilométriques       │     │
│  │                  hours[] JSONB · 24 créneaux par heure         │     │
│  │                  distances[] JSONB · 6 tranches (0-10 … >50km) │     │
│  │                  par direction (from / to / both)              │     │
│  └────────────────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  users_*       conducteurs et passagers actifs par territoire  │     │
│  │                unique_drivers, new_drivers                     │     │
│  │                unique_passengers, new_passengers               │     │
│  └────────────────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  behaviour_month  vue Comportements, par rôle (mois seulement) │     │
│  │                   actifs, primo, réguliers, médiane, ancienneté│     │
│  │                   rétention à 3 mois                           │     │
│  │  cohorts_month    cohortes EPCI et +, k = 1, 3, 6, 12          │     │
│  └────────────────────────────────────────────────────────────────┘     │
│                                                                         │
│  Export · 2 modèles  (vues, filtré sur valid_acquisition_status)        │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  export_opendata   trajet anonymisé pour data.gouv.fr          │     │
│  │                    coords arrondies (2-3 déc.), heure arrondie │     │
│  │                    à 10 min, INSEE start/end, distance km      │     │
│  └────────────────────────────────────────────────────────────────┘     │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  export_partners   trajet enrichi pour les AOM partenaires     │     │
│  │                    codes insee/epci/aom/dep/reg start & end    │     │
│  │                    identités opérateur · OI×3 + CI×3 dépliés   │     │
│  │                    cee_application, driver_revenue, distance   │     │
│  └────────────────────────────────────────────────────────────────┘     │
└─────────────────────────────────────────────────────────────────────────┘
```

Hors diagramme : `models/app_metabase/` (schéma `app_metabase`, 24 vues `mb_*`) expose des retraitements ad hoc au grain attendu par chaque dashboard Metabase — pas de convention de nommage générique comme les zones ci-dessus.

`models/app_partners/` (schéma `app_partners`, tables `campaigns_by_day` / `campaigns_by_month`, tag `daily`) alimente les graphs de l'espace partenaire. Le schéma et le SELECT du rôle lecture seule `datalake_partners_ro` (créé par l'infra) sont posés par la migration `0009_app_partners.sql`.
Seule source : les incitations `validated` du moteur de campagne (`zone_trusted.incentives` jointe à `carpools` sur `carpool_v2_id`), sans reconstruction de périmètre, pour afficher les mêmes trajets que l'APDF et l'export. `journeys` = trajets valides ayant une incitation `validated` de la campagne (montant nul compris), `incented_journeys` = dont montant > 0, jour = jour local du départ ; tables reconstruites en entier à chaque run. `incentives` relit 6 mois de la source et ne réécrit que les lignes nouvelles ou modifiées (pas de date de mise à jour côté API). Contrôle : `analyses/app_partners_vs_export.sql` (`dbt compile`, puis exécuter le SQL compilé).

Export CSV des trajets (worker d'export, `pipelines/helpers/export_query.py`) : les colonnes de texte libre fournies par les opérateurs ou issues des campagnes (identifiants opérateur, clés d'identité, nom de l'opérateur, noms et SIRET d'incitations, noms de campagnes) sont neutralisées contre l'injection de formules tableur. Si le premier caractère est `=`, `+`, `-`, `@`, tabulation ou retour chariot, la valeur est préfixée d'une apostrophe. Ces rares valeurs ne correspondent plus caractère pour caractère à l'identifiant source.

---

## Notion de direction : from / to / both

Les modèles `aggregated` et `exposed` sont déclinés selon **trois directions**, qui définissent le point de vue géographique sous lequel un trajet est comptabilisé :

| Direction | Signification                                                                                                                                            | Exemple                                                        |
| --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| `from`    | Le trajet est compté dans le territoire de **départ**                                                                                                    | un trajet Lyon → Paris est dans `dep_from` de Lyon             |
| `to`      | Le trajet est compté dans le territoire d'**arrivée**                                                                                                    | le même trajet est dans `dep_to` de Paris                      |
| `both`    | Le trajet est compté **deux fois** : dans le territoire de départ ET dans celui d'arrivée, sauf s'il est intra (départ = arrivée, compté une seule fois) | utilisé pour les statistiques de fréquentation d'un territoire |

**Conséquence :** `SUM(carpools) sur both` ≈ `SUM(from) + SUM(to)` pour les trajets non intra. Les modèles `both` sont donc la vue d'un territoire indépendamment du sens du trajet, utilisée dans la plupart des dashboards.

---

## Territoires custom

Territoires définis en prod avec `just api territory:perimeter` (versions de `territory.territory_perimeters`, lues via FDW). `code` = `territory_id` prod.

| Modèle                                               | Rôle                                                                                                                               |
| ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `trusted.custom_perimeters`                          | `(code, arr, valid_from, valid_until)` en intervalles disjoints, même règle de version que `territory.get_arr`                     |
| `trusted.custom_perimeters_agg`                      | Pendant de `perimeters_agg` (`type = 'custom'`, libellé = nom du territoire), un millésime par année où une version est en vigueur |
| `aggregated.territory_{grain}_custom_{from,to,both}` | `territory_model('custom', …)` : un trajet compté une seule fois par territoire, `is_intra` = départ et arrivée dans le territoire |
| `aggregated.location_{grain}_custom`                  | `location_model('custom', …)` : heatmap H3 des trajets touchant le territoire                                                     |
| `aggregated.od_{grain}_custom`                        | `(code, code)` = trajets internes, `(code, 'ext')` = entrants/sortants : pour les chiffres clés, pas de flux entre territoires custom |
| `exposed.observatory_custom_perimeters`              | `(code, year, arr)` : communes de chaque territoire par millésime, lu par l'API (pendant de `observatory_perimeters`)            |

L'appartenance trajet × territoire est résolue par côté dans `filtered_carpools` (les territoires peuvent se recouvrir). Les agrégats sont incrémentaux comme les autres : la fenêtre est globale à la table, donc **la création ou la modification d'un périmètre ne s'applique pas à l'historique toute seule**. Recalculer depuis le `valid_from` de la version concernée :

```bash
just custom-recompute 2024-01-01
```

La recette recalcule aussi l'exposé observatoire (users, occupation, distribution, incentive, location, od), dont la fenêtre incrémentale ne remonte qu'à la dernière période : `--vars '{exposed_types: [custom]}'` supprime puis réécrit tout l'historique des seuls territoires custom, sans relire les autres types (macro `exposed_types`). Exige des tables exposées existantes, sans `--full-refresh`.

---

## Macros

Toute la génération de code des 551 modèles agrégés repose sur des macros Jinja organisées en trois familles.

### Macros de génération de modèles

Ces macros constituent le corps entier d'un fichier `.sql` — un appel suffit à générer un modèle complet avec sa configuration dbt, ses index et sa logique SQL.

| Macro             | Signature                   | Rôle                                                                                                                                                                      |
| ----------------- | --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `od_model`        | `(perim, grain)`            | Agrégation OD : paire `(territory_1, territory_2)` ordonnée par LEAST/GREATEST pour éviter les doublons directionnels. `com` = vue UNION ALL de `arr` + `plm`.            |
| `perimeter_model` | `(kind, perim, grain, direction, columns, keys, key_ids, filtered_args, on_schema_change)` | Squelette commun de `territory_model`, `fraud_model`, `operators_model` et `incited_carpools_model`. `both` = UNION ALL start + end en excluant les intra sur le second membre. `com` = vue UNION ALL de `arr` + `plm`, colonnes énumérées par nom depuis `arr`. |
| `territory_model` | `(perim, grain, direction)` | Agrégation par territoire. Mode strict : les codes hors-périmètre sont NULL (pas de fallback). |
| `fraud_model`     | `(perim, grain, direction)` | Par opérateur, sans filtre `valid_acquisition_status` — comptabilise tous les statuts pour mesurer fraudes et anomalies. |
| `operators_model` | `(perim, grain, direction)` | Comme `territory_model` avec `operator_id` et `operator_name` en clés supplémentaires. |
| `aom_financials_model` | `(perim, grain)` | Stats financières des vues `mb_aom_*` (aom/aomreg, day/month, direction both) : incitations de l'AOM du périmètre (self) ou d'une autre AOM (other), ventilations intra/inter, quantiles de distance. Self/other lus sur les lignes `operator_incentives` / `incentives`, pas sur les jsonb de `carpools`. |
| `incited_carpools_model` | `(perim)` | Compteurs de trajets incités (collectivité, opérateur, collectivité et opérateur, opérateur seul, autre), month, direction both, via `perimeter_model`. Lus par `mb_territory_monthly_carpools` et par `incentive_*` (groupes de trajets disjoints du graphique « qui finance »). Hors `territory_agg_columns`, dont ils sont sortis (migration 0006). |

Fenêtre de recalcul incrémental par grain, commune à toutes les macros (`grain_lookback(grain)`) :

| Grain      | Lookback                          |
| ---------- | --------------------------------- |
| `day`      | 3 jours                           |
| `month`    | 1 mois                            |
| `quarter`  | 1 trimestre                       |
| `semester` | 1 semestre                        |
| `year`     | 1 an                              |

Grains longs (`quarter`, `semester`, `year`) : `territory`, `operators`, `fraud`, `od` et `location` ne relisent pas les trajets, `rollup_model` somme les lignes du modèle `_month_` correspondant sur la fenêtre. Exceptions :

- `unique_drivers` / `unique_passengers` ne se somment pas. Pour `territory_*`, `rollup_uniques` les recompte en `COUNT(DISTINCT)` sur `user_arr_month` (présence mensuelle par arrondissement et côté du trajet) projeté sur le périmètre, ou `user_aomreg_month` pour aomreg both. Les grains longs de `operators` et `od` n'ont pas ces colonnes (migration 0007) : personne ne les lit.
- `territory` garde le calcul depuis les trajets pour `custom` (validité des versions à l'horodatage, pas au mois) et `aomreg` from/to (règle sur les deux extrémités du trajet).
- `trips` compte deux fois un trajet dont les passagers sont répartis sur deux mois.
- `user_arr_month` est bâti sur le périmètre `arr` : les `unique_*` des grains longs ignorent les trajets géocodés sur un code commune PLM (75056, 69123, 13055).

Le backfill (passe mensuelle puis annuelle) respecte déjà cet ordre.

### Macros des modèles exposés

Chaque famille de `exposed/observatory/` (`od`, `occupation`, `distribution`, `users`, `incentive`, `location`) est générée par une macro `<famille>_exposed(grain)` : les quatre fichiers `<famille>_{month,quarter,semester,year}.sql` n'en sont qu'un appel. `exposed_period(grain)` fournit la colonne de période, la clé de tri du lookback incrémental et son alias. `incentive` lit toujours `territory_month_*` et somme les mois (compteurs additifs).

### Macros de colonnes agrégées

Injectées dans les SELECT via `{{ macro_name() }}`.

| Macro                     | Colonnes produites                                                                                                                                    |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `od_agg_columns()`        | carpools, trips, unique/new drivers & passengers, revenue, contribution, distance, duration, OI×3, CI, hours_distribution[24], oc_distribution[A/B/C] |
| `territory_agg_columns()` | idem OD + intra_carpools, passenger_over_18, passenger_seats, dist_distribution[17 tranches 0-5km…80+]                                                |
| `fraud_agg_columns()`     | carpools, carpools_valid, carpools_invalid, carpools_fraud, carpools_anomaly, carpools_terms_violation                                                |
| `user_agg_columns()`      | carpools, trips, distance, duration, revenue, contribution, OI×3, CI, hours_distribution[24], oc_distribution[A/B/C]                                  |
| `incited_carpools_columns()` | carpools_collectivite_incentive, carpools_operator_incentive, carpools_collectivite_operator_incentive, carpools_operator_only_incentive, carpools_other_incentive (COUNT FILTER > 0) |

### Macros filtres et helpers

**`filtered_carpools(perim, ...)`** — CTE source de tous les modèles agrégés. Centralise la jointure temporelle sur `perimeters` (via `valid_from`/`valid_until`), le calcul du code géo selon le périmètre, le flag `is_intra`, le filtre `valid_acquisition_status`, et la jointure `users` pour `is_new_driver`/`is_new_passenger`.

**`time_filter(column, ...)`** — filtre temporel adaptatif : `MAX(incremental_date) - lookback` en mode incrémental, `default_start` en full-refresh. Surchargeable via `--vars 'start: 2024-01-01'` pour les backfills ciblés.

**`window_start(model_ref, column, ...)`** — calcule le début de fenêtre incrémentale : `MAX(incremental_date) - lookback_interval`, avec fallback sur `default_start` si la table est vide.

**`incremental_columns(date_col, grain)`** — génère les colonnes de date selon le grain : `incremental_date` seul pour `day`, plus `year`+`month`/`quarter`/`semester` pour les autres.

**`timezoned_ts(geo_code_col, datetime_col)`** — convertit UTC en heure locale selon le code géo. Gère les DOM-TOM : Guadeloupe/Martinique (971–972), Guyane (973), Réunion (974), Mayotte (976). Défaut : Europe/Paris.

**`delete_window(path_prefix, start, end)`** — supprime les données d'une fenêtre temporelle dans tous les modèles incrémentiaux d'un répertoire. Invoqué par `just dbt-recompute` avant de relancer les modèles.

**`user_presence(perim, direction, where)`** — projette `user_od_month` sur un périmètre avec les règles de `filtered_carpools(strict=true)` (aom sans les AOM régionales, aomreg sans les trajets internes à une AOM, millésime et versions custom à la date) : une ligne par code × usager × rôle × mois, `sum(carpools)` et `bit_or(active_days)`. `both` = union des codes départ et arrivée, une paire interne n'est comptée qu'une fois. `active_days` : bit n = jour n+1 du mois. Agrégats SQL (migration 0011), `bit_or` inclus : `active_days_list(active_days)` → jours actifs (`402653184` → `{28,29}`), `active_days_count(active_days)` → nombre de jours. Grouper par mois : le même bit vaut le même jour quel que soit le mois.

**`user_territory_presence` → `user_territory_first`, `territory_users_month`, `territory_cohorts_month`** — indicateurs usager par territoire (vue Comportements). `user_territory_presence` applique `user_presence` (both) aux types de l'observatoire (com = arr + plm) sur la seule fenêtre de calcul (mois courant et précédent, ou `[start, end)`). `user_territory_first` est remplie par anti-jointure, fenêtre après fenêtre : remplissage initial et reconstruction par `backfill-batch` mensuel depuis le début, dans l'ordre chronologique, table vidée avant. Primo national = même règle que `new_drivers` (roule sur le territoire le jour de son premier trajet) ; régulier = au moins 4 jours actifs dans le mois ; rétention à 3 mois = `retained_users / cohort_size` pour `k = 3` (cohortes calculées pour k = 1, 3, 6, 12, hors com).

**`carpools_perim_join()`** — fragment SQL de double LEFT JOIN sur `perimeters` (start et end) avec filtre `valid_from`/`valid_until`, réutilisé dans `filtered_carpools`.

**`group_by_grain(grain, start_index)`** — génère les positions de colonnes pour le `GROUP BY` selon le grain (le nombre de colonnes de date varie).

---

## Premier remplissage — initialisation complète

Séquence à exécuter **une seule fois** pour peupler le datalake from scratch.

> **Depuis un pod du cluster (recommandé pour un gros backfill)** : une fois `zone_raw`
> semée (étape 1), tout l'enchaînement tient en une commande idempotente et rejouable —
> ```bash
> just backfill all            # ou : just backfill all 2019-01-01 2027-01-01
> ```
> Elle enchaîne migrations → stats FDW → geo → trusted → agrégé → exposé, avec le **profil
> mémoire borné et les threads déjà réglés par couche** (rien à ajuster à la main). Les
> étapes détaillées ci-dessous restent utiles pour rejouer une couche isolément.

### Étape 0 — Migrations (fonctions + extensions)

```bash
just migrate
```

Applique les objets DB que dbt ne gère pas (idempotent, tracé dans `schema_migrations`) : la fonction `ts_ceil`, les **extensions `h3` / `h3_postgis`** (indispensables à `trusted.carpools`, qui indexe les positions en cellules H3 — sans elles l'étape 3 échoue), les **extensions `unaccent` / `pg_trgm` + la fonction `immutable_unaccent`** (recherche de territoires insensible aux accents, cf. `0005_search_extensions.sql`) et le **tuning FDW** (`fetch_size`, `use_remote_estimate` sur le serveur `postgres_fdw` — scans cross-DB 10–100× plus rapides). Le serveur FDW lui-même reste créé par l'ops (OpenTofu).

### Étape 1 — Données géographiques de référence

```bash
just pipeline-raw
```

Charge les données IGN 2025 (GPKG), CEREMA AOMs, mouvements INSEE, campagnes et aires de covoiturage depuis `<bucket>/seeds/` vers `zone_raw`. **Toutes les sources vivent dans notre S3** : les jeux data.gouv.fr / transport.data.gouv.fr sont recopiés au préalable via `just mirror <url> <clé>` (l'amont data.gouv est peu fiable), puis traités comme les autres. Le géo passe par **ogr2ogr** (streaming natif → PostGIS, remplace duckdb-spatial qui segfaultait) et le tabulaire par **COPY psycopg** dans des tables typées explicitement en config. Inclut géométries complètes, simplifiées et centroïdes pour communes, EPCIs, départements et régions. Chaque source porte en config son empreinte (`sha256`), sa taille et sa date d'upload : **intégrité vérifiée systématiquement** — une source sans empreinte committée est refusée (`just checksum` pour la calculer). La config `seed_raw.json` fait office de lock.

`insee_mobpro_2023` (fichier détail [Mobilités professionnelles RP2023](https://www.insee.fr/fr/statistiques/9004795), géographie au 01/01/2025) est uploadé à la main : l'INSEE ne publie qu'un parquet ou un CSV zippé séparé par `;`, que le seed ne lit pas. Conversion une fois par millésime, sans dépendance de plus :

```bash
duckdb -c "COPY (FROM 'RP2023_mobpro.parquet') TO 'insee_mobpro_2023.<ts>.csv' (HEADER, DELIMITER ',')"
```

Une ligne = un individu : compter avec `sum(poids_individu)`, jamais `count(*)`.

Modèles : `zone_trusted.mobpro` (navettes par arrondissement de résidence et de travail, codes ramenés au dernier millésime, construit par `pipeline-trusted-geo`), puis `zone_exposed.observatory_mobpro_od` (actifs par liaison non orientée, mailles de `od_*`) et `zone_exposed.observatory_mobpro_territory` (actifs résidents, part en voiture, part travaillant hors du territoire ; custom compris, sur les communes du dernier millésime). Les AOM régionales suivent la règle `aomreg` des trajets (toute la région, hors navettes internes à une AOM) et sont exposées en `aom`, comme dans `od_*`. Voiture = `TRANS = 5` ; frontaliers exclus (`DCFLT <> 99999`).

### Étape 2 — Zone trusted géographique

```bash
just pipeline-trusted-geo
```

Construit la hiérarchie géographique dans `zone_trusted` (`perimeters`, `perimeters_agg`, `com_evolution`). Base pour tous les JOINs géographiques des carpools. Les tables `perimeters`/`perimeters_agg` sont reconstruites par `DROP … CASCADE`, ce qui supprime les vues aval de `zone_exposed` (et laisse les tables aval sur l'ancien millésime) : la recette enchaîne donc systématiquement un `dbt run` de toute la zone exposée.

### Étape 2 bis — Stats des tables distantes (FDW)

```bash
just analyze-sources
```

`ANALYZE` les foreign tables `dlk_import.*`. Autovacuum ne les analyse jamais (elles n'ont pas de tuples locaux), donc sans ce pas leurs stats locales restent vides (`reltuples = -1`). À lancer une fois avant le backfill lourd : le planner s'appuie dessus pour les fragments de requête non délégués au serveur distant. Les stats côté serveur distant (base de l'API, ce que lit `use_remote_estimate`) sont, elles, entretenues par l'autovacuum de l'API.

Une vue ajoutée à `dlk_export` côté API n'apparaît pas toute seule dans `dlk_import` : le bootstrap FDW est manuel (dépôt infra, `tf/datalake.tf`). Une fois l'API déployée, importer la nouvelle vue connecté en `datalake` (propriétaire du serveur et de `dlk_import` ; serveur `covoiturage_production_srv` en prod, `SELECT srvname FROM pg_foreign_server` ailleurs), puis `just analyze-sources` :

```sql
IMPORT FOREIGN SCHEMA dlk_export
  LIMIT TO (territory_territory_group_selector, territory_territory_perimeters)
  FROM SERVER covoiturage_production_srv INTO dlk_import;
```

### Étape 3 — Backfill de la couche trusted (FDW)

```bash
just backfill trusted            # chunk mensuel, 2019 → 2027 par défaut
```

Construit les 5 modèles incrémentaux lus via FDW (`carpools_geo_correction`, `cee`, `incentives`, `operator_incentives`, puis `carpools` qui indexe les positions en cellules H3). Chunk **mensuel** (toujours, quelles que soient les dates passées), `delete + insert` par fenêtre (idempotent, pas de "phantom rows"). **Mono-thread volontaire** : la concurrence sur le remote prod partagé dégrade chaque modèle par contention et charge la prod. La mémoire est bornée par session (`BACKFILL_PGOPTIONS` : `work_mem` réduit + gather non parallèle) — sans quoi `work_mem` × workers × threads fait sauter le backend (OOM, « SSL SYSCALL error: EOF »). Le chunk mensuel borne en plus le pic mémoire du pod (le chunk annuel OOM sur les années denses). Le débit FDW vient de `fetch_size`/`use_remote_estimate` posés côté serveur à l'étape 0.

### Étape 4 — Agrégations historiques complètes

```bash
just backfill aggregated         # 2019 → 2027 par défaut
```

Lance les ~470 modèles agrégés sur toute la période. Lectures **locales** (les modèles trusted sont désormais matérialisés localement, plus de FDW) → **multi-thread** (`DBT_THREADS=6`) sous le même profil mémoire borné. `filtered_carpools` → `time_filter` honore `--vars start/end`, en deux passes :

- **mensuelle** pour les grains jour et mois, bornes étendues au 1er du mois ;
- **annuelle** pour trimestre, semestre et année, bornes étendues au 1er janvier.

Une tranche plus courte que le grain remplacerait sa ligne par le seul morceau calculé (`delete+insert` par clé) : lancé en mensuel, un modèle annuel ne garderait que décembre. Les deux passes tournent même si la première a des échecs.

`backfill-batch` va jusqu'au bout de la période même si une tranche échoue, puis sort en erreur en listant les commandes de reprise des tranches en échec.

### Étape 5 — Zone exposed

```bash
just backfill exposed
```

Matérialise les ~23 tables observatory et export (lectures locales, multi-thread), disponibles pour `app-observatory` et les exports S3.

---

## Pipeline quotidien

```
just pipeline-daily
= dbt run --select tag:daily

  trusted.carpools          ← delete + insert sur D-3 → today
  trusted.incentives        ← relit 6 mois, réécrit les lignes modifiées
  trusted.cee
        │
        ▼
  aggregated.*  grain=day   ← lookback 3 jours
  (+ refresh month          ← lookback 1 mois si 1er du mois)
        │
        ▼
  exposed.observatory.*     ← recalcul du mois courant
  exposed.export.*          ← exports S3
        │
        ▼
  dbt test (Elementary)     ← carpools_row_count, key_fields, missing_rows…
```

**Pourquoi le lookback 3 jours ?** Les données de l'API peuvent arriver avec du retard (corrections géo, labels fraude). Supprimer et réinsérer les 3 derniers jours à chaque run garantit la cohérence sans full-refresh.

---

## Commandes clés

| Action                                 | Commande                                                           |
| -------------------------------------- | ------------------------------------------------------------------ |
| Lister toutes les commandes            | `just`                                                             |
| Pipeline du jour                       | `just pipeline-daily`                                              |
| Backfill d'un modèle sur une période   | `just backfill-batch trusted.carpools month 2024-01-01 2025-01-01` |
| Recompute d'une fenêtre précise        | `just dbt-recompute trusted.carpools 2024-06-01 2024-06-30`        |
| Docs dbt en local                      | `just docs-serve`                                                  |
| Lint SQL                               | `just lint`                                                        |
| Générer les YAMLs d'un layer           | `just osmosis-refactor trusted`                                    |
| Export data.gouv (debug, sans publier) | `just datagouv --debug --start 2026-07-01 --end 2026-08-01`        |
| Export des millésimes vers la prod     | `just export-perimeters`                                           |
| Carte des flux par tronçon (OSRM)     | `just pipeline-routing 2025-01-01 2026-01-01`                      |

`just datagouv --debug [--start … --end …]` exécute l'export **sans publier** sur data.gouv :
dépose CSV/description/rapport horodatés sous `datagouv/logs/` et imprime un verdict d'invariants
de cohérence (exit 1 si un invariant dur est cassé). À lancer dans le pod datalake pour debugguer
sur de vraies données.

`just pipeline-routing <from> <to>` construit la carte des flux par tronçon de route (`models/routing/`, tag `routing`, hors pipeline quotidien) pour les trajets de `[from, to)`, deux débuts de mois :

1. `h3_od_month` : flux orientés départ → arrivée entre cellules H3 z8 des trajets entre deux communes de 80 km au plus (périmètre de `/flux`), avec le centre des cellules ;
2. `just route-od [--limit N] [--dry-run]` route avec OSRM les paires absentes du cache `zone_raw.osrm_route` (suite des nœuds OSM) / `zone_raw.osrm_node` (coordonnées), tables créées par la commande elle-même (pas par dbt : un `--full-refresh` viderait le cache). Interruptible et relançable sans perte ;
3. `route_trim` : route sans sa partie dans la cellule de départ et d'arrivée, incrémental (seules les nouvelles paires sont coupées, la cellule des nœuds étant calculée à la volée par `osrm_node_h3`, éphémère) ;
4. `edge_flows` (trajets, nombre de paires de cellules et trajets de la paire dominante par tronçon `(node_a, node_b)` et par période, sens cumulés), un mois à la fois (`routing_grain: month`) ;
5. pour chaque année **entièrement** couverte : `edge_flows_year_part` groupe de paires par groupe (`routing_bucket` de 0 à `routing_buckets` − 1, 12 par défaut, variable d'environnement `ROUTING_BUCKETS`), puis `edge_flows` en `routing_grain: year` recombine l'année (trajets et paires sommés, paire dominante = maximum : les groupes de paires sont disjoints) ;
6. `edge_geom` : géométrie de chaque tronçon, une ligne toutes périodes confondues.
7. `edge_flows_map` (`zone_exposed`) : carte publiée, lue par api-datalake pour les tuiles vectorielles. Tronçons d'au moins `edge_flows_classes[0]` trajets et `edge_flows_min_pairs` paires de cellules (anonymisation), classe `flow_class` de 1 à 6 selon les bornes de `edge_flows_classes`, tronçons contigus d'une même classe fusionnés (par carré de 0,5°) et simplifiés à 30 m, en EPSG:3857.

`edge_flows` a une ligne par période : `year` + `month` pour chaque mois, `year` + `month` vide pour chaque année complète. Un passage remplace les périodes de sa fenêtre et garde les autres. Mois et groupes sont découpés parce qu'une requête sur une année entière dépasse les ~3 h au bout desquelles la connexion à l'instance est coupée (un mois ≈ 20 min). Un `--full-refresh` d'`edge_flows` ne garde que la fenêtre courante : les autres périodes sont à recalculer (depuis le cache, sans nouveau routage). Seul le cache OSRM coûte cher à reconstruire : la première année route la plupart des paires, les suivantes seulement les nouvelles.

La recette fixe `PGOPTIONS` à un keepalive TCP de 5 min. Les cellules H3 utilisent `h3_latlng_to_cell` : l'ancien nom `h3_lat_lng_to_cell` envoie un WARNING par appel, que dbt accumule en mémoire jusqu'à faire expulser le pod.

Variables : `OSRM_URL` (dans le cluster `http://osrm.extension-osrm.svc.cluster.local`, en local `just forward osrm` depuis le dépôt infra) et `OSRM_DATASET` / var dbt `osrm_dataset` (date de l'import OSM servi, défaut `2023-12-21`). L'instance OSRM sert aussi l'API de prod : garder `--concurrency 2` (défaut) et lancer la nuit.

`just export-perimeters [--year N …] [--last 2]` dump les 2 derniers millésimes de `zone_trusted.perimeters` (ou ceux passés en `--year`) et `zone_trusted.com_evolution` au format du schéma `geo` de la prod : `pg_dump` custom de `geo_export.perimeters` et `geo_export.com_evolution`, écrit dans `tmp/geo/` (ignoré par git, option `--out-dir`) et uploadé sous `S3_BUCKET/geo/` avec son `.sha256`. Requiert `pg_dump` ≥ version du serveur (`nix develop`). Import : `geo-import stage <nom du dump>` dans le pod geo-import, ou `just geo-import tmp/geo/<nom du dump>` en local, qui remplace `geo.perimeters` (voir `api/src/db/README.md`).

---

## Développement local

**Prérequis :** Python 3.13, uv, Docker, direnv

**Setup :**

1. `direnv allow` — active le virtualenv automatiquement au `cd`
2. `cp .env.example .env` et renseigner les variables (voir `.env.example`)
3. `just` pour lister les commandes disponibles

**Postgres local :**

```bash
docker compose up -d postgres   # image docker/postgres : postgis + h3 + contrib (unaccent, pg_trgm) déjà présents
just migrate                     # crée les objets DB non gérés par dbt : fonctions (ts_ceil, immutable_unaccent, active_days_list/count) + extensions (h3, unaccent, pg_trgm)
```

`just migrate` est idempotent et rejouable ; à relancer après chaque nouvelle migration ajoutée sous `migrations/`. Voir [Étape 0 — Migrations](#étape-0--migrations-fonctions--extensions).

---

## CI/CD

### Validation PR (`.github/workflows/quality-datalake.yml`)

Déclenché sur chaque PR touchant `datalake/`. Quatre jobs parallèles :

- `uv lock` — vérifie que le lockfile est à jour
- Dockerfile build — smoke test de l'image de production
- `dbt parse` — valide la syntaxe et les références des modèles
- sqlfluff lint — contrôle le style SQL (non-bloquant)

### Déploiement (`.github/workflows/deploy-datalake.yml`)

Déclenché sur push vers `main` (production) ou `datalake` (staging). Construit et pousse une image Docker vers :

```text
ghcr.io/betagouv/preuve-covoiturage/datalake:YYYY-MM-DD.HHMM
```

Déploiement FluxCD sur Kubernetes géré dans le dépôt ops (séparé).

TLS Postgres : ni le profil dbt ni `pg_conninfo()` ne fixent `sslmode`, libpq lit donc `PGSSLMODE` et `PGSSLROOTCERT` (ex. `verify-full` + CA en prod, rien en local). Ne pas ajouter `sslmode` au profil : il écraserait `PGSSLMODE`.

---

## Commandes dbt utiles

Générer un YAML sources depuis une table :

```bash
dbt run-operation generate_source --args '{"schema_name": "fraudcheck", "database_name": "local","generate_columns": true, "table_names":["labels"]}' --profiles-dir ./profiles/
```

Générer un YAML modèle depuis un modèle existant :

```bash
dbt run-operation generate_model_yaml --args '{"model_names": ["interoperators_labels_by_month"]}' --profiles-dir ./profiles/
```

---

## Glossaire

| Terme                             | Définition                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **OI**                            | _Operator Incentive_ — incitation versée par un opérateur ou une collectivité **en dehors** du RPC, déclarée par l'opérateur dans la déclaration de trajet. Subdivisée en `oi_collectivite` (versée par une AOM), `oi_operator` (versée par l'opérateur lui-même), `oi_other` (autre).                                                                                                                                                                                                                                                                                                                                                                   |
| **CI**                            | _Campaign Incentive_ — incitation calculée et versée **par le RPC** via une campagne incitative (`campaigns` JSONB). Comptée dans `ci_collectivite`, `ci_amount_total`, `ci_result_total`.                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| **Classe opérateur A/B/C**        | Niveau de certification de l'opérateur par le RPC. A = certification légère, B = intermédiaire, C = maximale (contrôle d'identité, preuve forte). Impacte l'accès aux incitations.                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| **acquisition_status**            | Statut de la déclaration du trajet : `ok` (accepté), `terms_violation_error` (CGU non respectées), autres codes d'erreur d'acquisition.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| **valid_acquisition_status**      | Booléen dérivé de `acquisition_status` : `true` si le trajet est valide pour les statistiques et exports. Filtre de base dans `export_opendata` et `export_partners`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| **fraud_status / anomaly_status** | Labels issus des moteurs de détection. `failed` = détection positive (fraude ou anomalie avérée).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| **is_intra**                      | `true` si le code géo de départ = code géo d'arrivée au niveau considéré. Ces trajets sont comptés une seule fois dans les agrégats `both`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| **H3 z8 / z9**                    | Indexation géospatiale hexagonale (bibliothèque H3 d'Uber). z9 ≈ maille de ~0,1 km², z8 ≈ 0,7 km². Utilisée pour les agrégats fraude et la détection de patterns géographiques.                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| **arr / com / plm**               | Trois vues du niveau communal. `arr` = maille la plus fine : arrondissement municipal pour Paris (75101…), Lyon (69381…) et Marseille (13201…), commune IGN pour tout le reste. `plm` = Paris, Lyon et Marseille vus comme une **commune entière** (75056, 69123, 13055), agrégation de leurs arrondissements. `com` = UNION de `arr` + `plm` : toutes les communes de France, avec les 3 villes PLM présentes **deux fois** (une fois découpées en arrondissements via `arr`, une fois en tant que ville entière via `plm`).                                                                                                                            |
| **epci / aom / aomreg**           | `epci` = Établissement Public de Coopération Intercommunale. `aom` = Autorité Organisatrice de la Mobilité (source CEREMA) — **exclut les 14 AOMs régionales** (filtrées via `aom_region`). `aomreg` = ces 14 AOMs régionales uniquement (régions qui exercent elles-mêmes la compétence mobilité : Bretagne, Occitanie, Normandie…), avec les **trajets intra-AOM exclus** : à l'échelle d'une région entière, comptabiliser les trajets dont le départ et l'arrivée sont dans la même AOM noierait les flux inter-territoires. Les deux niveaux sont complémentaires et couvrent ensemble toutes les AOMs. Défini dans `seeds/trusted/aom_region.csv`. |
| **CEE**                           | _Certificat d'Économie d'Énergie_ — dispositif réglementaire pour lequel certains trajets sont éligibles.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| **Lookback**                      | Fenêtre temporelle sur laquelle un modèle incrémental supprime et reinsère les données à chaque run, pour absorber les corrections tardives de l'API.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |

---

## Contribuer — ajouter un modèle

### Nouveau périmètre géographique

1. Ajouter la couche source dans `pipelines/config/raw/seed_raw.json`
2. Déclarer la table dans `models/sources/raw.yml`
3. Ajouter le code dans `models/trusted/perimeters.sql` et `perimeters_agg.sql`
4. Créer les fichiers modèles agrégés en appelant les macros existantes :

```sql
-- models/aggregated/territory/day/territory_day_<perim>_from.sql
{{ territory_model('newperim', 'day', 'from') }}
```

1. Répéter pour les 5 grains × 3 directions = 15 fichiers (utiliser un script shell ou copier depuis un périmètre existant)
1. Ajouter le périmètre dans les `type_map` (`type_direction_map` pour `distribution`) des macros `macros/models/exposed/observatory/*_exposed.sql`

### Nouveau grain temporel

1. Ajouter l'entrée dans `grain_lookback` (`macros/helpers/grain_lookback.sql`)
2. Ajouter le grain dans la macro `incremental_columns` (`macros/helpers/incremental_columns.sql`) et `group_by_grain`
3. Créer les fichiers modèles (un par périmètre × direction) dans le sous-dossier correspondant

### Nommage des fichiers

```text
models/aggregated/<famille>/<grain>/<famille>_<grain>_<perim>_<direction>.sql
```

Exemple : `models/aggregated/territory/month/territory_month_epci_both.sql`

Le contenu est toujours une simple invocation de macro :

```sql
{{ territory_model('epci', 'month', 'both') }}
```
