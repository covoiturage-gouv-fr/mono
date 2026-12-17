# Migrations

## Prérequis

- `psql`, `pg_dump`, `pg_restore` (`geo-import`)
- `sha256sum`

## Commandes disponibles

- `just migrate` : joue toutes les migrations ; une base neuve a un schéma `geo` vide, la remplir avec `geo-import`
- `just seed` : joue toutes les migrations et charge les données de test de `src/db/seeds`
- `just seed-synthetic <profil> [date]` : génère un jeu de données fictif plus volumineux sur une base migrée dont
  `geo.perimeters` est chargée, voir `synthetic/README.md`
- `just fake-generate --seed <s> --scale small|medium|large [--reset] [--dex]` : jeu de données entièrement fictif
  pour le local, la recette et le pentest (`fake/`), voir `../../README.md`
- `just geo-import <fichier> [sha256]` : remplace `geo.perimeters` et met à jour `com_evolution` depuis le datalake

## Migrations

Le code de migration vit uniquement dans `src/db` (`migrator/`, `seeds/`) : le runtime de l'API ne l'importe pas
(vérifié par `runtime-isolation.unit.spec.ts`). Les migrations sont jouées par le hook predeploy via
`src/db/cmd-migrate.ts`. L'image Node n'embarque ni `seeds/`, ni `fake/`, ni `synthetic/`, ni `cmd-seed*.ts`, ni leurs
recettes (`api/data.just`) : `Migrator.seed()` charge les seeds à la demande. `just seed` n'accepte que `APP_ENV`
`local`, `test` ou `dev`, jamais `NODE_ENV=production`.

Les migrations sont jouées dans l'ordre de leur nom, dans le dossier `src/db/migrations`. La table `public.migrations`
(créée par le migrator) garde leur nom : `/<horodatage>-<nom>`, sans `.sql`, unique. Un verrou consultatif
(`pg_advisory_lock`) empêche deux migrateurs de tourner en même temps sur une base.

### Baseline

`20261209100001-baseline.sql` remplace les migrations historiques (jusqu'à `/20261209100000-create-territory-search`) :
schéma de la prod (`pg_dump -s --no-owner --no-acl`), extensions en tête, schéma `dlk_export` et droits de
`datalake_fdw` (si le rôle existe).

- Base vide : la baseline est jouée, puis les migrations suivantes.
- Base existante : si `/20261209100000-create-territory-search` est jouée, le migrator inscrit la baseline sans la
  jouer, puis joue les migrations suivantes. Une base plus ancienne est refusée : la mettre à jour avec les migrations
  historiques (avant next26).

Extensions de la prod (PostgreSQL 17) : btree_gist 1.7, h3 4.2.3, intarray 1.5, pgcrypto 1.3, postgis 3.5, tablefunc
1.0, unaccent 1.1, uuid-ossp 1.1.

Hors baseline : schémas alimentés hors migrations (`campaigns_analytics`, `metrics`, `stats`), legacy carpool v1
(`acquisition`, `carpool`, `payment`) et objets ad hoc de `public`. Le schéma `geo` n'a que la structure créée par les
migrations historiques : son contenu vient de `geo-import`.

## Périmètres géographiques et millésimes

`geo.perimeters` contient les 2 derniers millésimes exportés du datalake (`zone_trusted.perimeters`), avec `valid_from`
/ `valid_until`. Une recherche sur une année plus ancienne (`geo.get_latest_millesime_or`) retombe sur le dernier
millésime.

```shell
# datalake : 2 derniers millésimes (--year pour choisir) + com_evolution
just export-perimeters
# api (psql, pg_restore >= version du serveur)
just geo-import ../datalake/tmp/geo/perimeters_2025-2026.<ts>.pgdump
```

`geo-import` appelle `src/db/geo/import.sh run` : vérification du dump contre son `.sha256` (`verify`), restauration
dans le schéma `geo_export` (`stage`), garde-fou et rapport (`check.sql`), puis `import.sql` dans la même transaction
(`apply`) :

- `geo_export.perimeters` remplace `geo.perimeters`. Au premier import, l'ancienne table est gardée en
  `geo.perimeters_legacy` (sauvegarde, plus jamais lue) ; ensuite la table remplacée est gardée en `geo.perimeters_prev`
  (retour arrière = deux `RENAME`) ;
- refus si le dernier millésime importé est plus ancien que celui en service ou a moins de 90 % de ses lignes ;
- `geo.com_evolution` (sans versions) : les années couvertes par l'export (depuis 2020) sont remplacées, les plus
  anciennes (2019) conservées.

En prod, le script tourne depuis l'image `docker/geo-import/prod` (psql + pg_restore 17), étape par étape, avec le seul
nom du dump : voir `src/db/geo/RUNBOOK.md`. Tests du script (sans base) : `bash src/db/geo/import.test.sh`.
