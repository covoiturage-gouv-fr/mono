# api-datalake

API de lecture de l'**observatoire public** du RPC, servie directement depuis le
datalake. Remplace le service `observatory` de l'API Deno, qui lisait les modèles
analytiques (`observatoire_stats.*`, `trusted_zone.*`, `raw_zone.*`) dans la base de
l'API — modèles désormais déménagés dans la base `datalake_production`.

**Stack :** Python 3.13 · uv · FastAPI · psycopg 3 (pool) · Redis (cache) · h3

## Pourquoi une API séparée

Le FDW datalake est **unidirectionnel** (le datalake lit l'API, jamais l'inverse).
L'observatoire est une API de lecture **synchrone** : impossible de l'inverser en
worker. On la déplace donc là où vivent les données — le datalake — pour lire
`zone_exposed.*` en local, sans requête cross-base.

## Architecture

```
app-observatory (Next.js)
      │  GET /v3/observatory/*
      ▼
api-datalake (FastAPI)  ──►  Redis (cache gzip, clé versionnée sur la publication)
      │  lecture locale
      ▼
datalake_production  ·  zone_exposed.{od,incentive,distribution,occupation,location}_*
```

- **Cache** : payload **gzippé** stocké tel quel dans Redis et servi en
  `Content-Encoding: gzip`. Clé = route + params + version de publication
  (cutoff de publication + compteur `obs:cache:version` que le
  pipeline dbt incrémente à chaque publication).
  Chaque MISS écrit aussi une **copie de secours** indexée par le cutoff mais pas par
  le compteur (`obs:stale:<cutoff>:*`, TTL `CACHE_STALE_TTL_SECONDS`, 7 j), hors
  endpoint de recherche. Si la requête SQL dépasse `DB_STATEMENT_TIMEOUT_MS`, la copie
  est servie (`X-Cache: STALE`, `Cache-Control: no-store`) ; sans copie, réponse 503 +
  `Retry-After: 120`.
- **Fenêtre de publication** : un mois est publié 2 jours après sa fin
  (`period.published_until`, borne supérieure exclusive `YYYY-MM-DD`). Le mois en cours
  n'est jamais servi ; le cutoff change le 3 de chaque mois, ce qui renouvelle les clés
  de cache.

## Versioning

- **Contrat public = le préfixe d'URL `/v3`** (`API_VERSION` dans `main.py`). Toutes les
  routes observatoire sont servies sous `/v3/observatory/...`. Les changements **additifs**
  restent en `/v3` ; un changement **cassant** se fait en ajoutant `/v4` — on ne casse
  jamais `/v3` en place. Les sondes `/health` et `/health/ready` sont **hors contrat** (ops),
  non versionnées, de même que `/robots.txt` (tout interdit, servi aussi en maintenance).
- **Artefact = tag d'image Docker** `datalake-api:<horodatage>-<sha court>` (build → commit).
  Pas de semver / release applicative (data-only, hors du gate semantic-release).

## Modules

| Module | Rôle |
| --- | --- |
| `config.py` | Variables d'environnement (base `DBT_*`, Redis, cutoff, CORS) |
| `access_log.py` | Journal d'accès JSON (une ligne par requête) |
| `db.py` | Pool psycopg async (lecture seule) |
| `cache.py` | Clé de cache versionnée + gzip du payload |
| `period.py` | Fenêtre de publication + cutoff du dernier enregistrement |
| `helpers.py` | Allowlist des types de territoire |
| `repositories/observatory.py` | Requêtes SQL sur `zone_exposed` |
| `routers/observatory.py` | Endpoints publics |
| `routers/internal_partners.py` | Routes internes espace partenaire (clé Bearer) |
| `repositories/partners.py` | Requêtes SQL sur `app_partners.*` |

## Routes internes

Chiffres des graphs de l'espace partenaire, appelés par l'API Deno (qui impose le périmètre
operator/campagne). **Jamais routées par Envoy**, hors `/v3`, absentes de l'OpenAPI.

- `GET /internal/v1/partners/campaigns/{campaign_id}/by-day?from=YYYY-MM-DD&to=YYYY-MM-DD[&operator_id=N]`
  -> `[{start_date, operator_id, journeys, incented_journeys, incentive_amount}]`
  trié `start_date, operator_id` (bornes incluses, `from`/`to` obligatoires).
- `GET /internal/v1/partners/campaigns/{campaign_id}/by-month[?year=YYYY][&operator_id=N]`
  -> `[{year, month, operator_id, journeys, incented_journeys, incentive_amount}]`
  trié `year, month, operator_id`.
- Mesures NULL -> 0 ; paramètres invalides -> 422. Source : `app_partners.campaigns_by_{day,month}`.

Variables d'environnement :

| Variable | Rôle |
| --- | --- |
| `DATALAKE_INTERNAL_KEY`, `DATALAKE_INTERNAL_KEY_NEXT` | Clés `Authorization: Bearer` ; l'une ou l'autre est acceptée (rotation) |
| `PARTNERS_DB_USER`, `PARTNERS_DB_PASSWORD` | Rôle PG `datalake_partners_ro` (même host/port/base que `DBT_*`) |

- **Échec fermé** : aucune clé configurée -> 503 sur toutes les routes internes ; mauvaise
  clé ou absente -> 401. Pool partenaires non configuré -> 503. `/health`, `/health/ready` et
  les routes publiques n'en dépendent pas.
- **Cache** : Redis, préfixe `partners:`, clé = route + params + version de publication, TTL 1 h,
  **pas de copie STALE**. Redis en panne -> lecture directe en base ; timeout SQL -> 503 + `Retry-After`.
- Table `app_partners.*` absente (dbt pas passé) ou droits non posés (`UndefinedTable`, `InsufficientPrivilege`) -> 503 + `Retry-After` sur les routes internes uniquement.

## Journal d'accès

Une ligne JSON par requête sur stdout, dans tous les environnements (sondes `/health` et
`/health/ready` exclues tant qu'elles réussissent). Il remplace le journal d'accès d'uvicorn (`--no-access-log`).

```json
{"ts": "2026-11-10T10:37:14.509+00:00", "level": "info", "ip": "203.0.113.7", "request_id": "0123abcd", "method": "GET", "route": "/observatory/location", "status": 200, "duration_ms": 65}
```

- `route` : gabarit de la route, absent sans correspondance (404, 503 de maintenance). Jamais
  de chemin brut, de query string, de corps, de cookie ni de jeton.
- `request_id` (`X-Request-Id`) et `pentest_id` (`X-Pentest-Id`) : absents si l'en-tête
  l'est ; valeurs réduites à `[A-Za-z0-9._-]`, 64 caractères au plus.
- `sub`, `role` : présents si l'authentification les a posés sur `request.state`.
- `ip` : uvicorn ne croit `X-Forwarded-For` que si le pair figure dans
  **`FORWARDED_ALLOW_IPS`** (IP ou CIDR, séparés par des virgules). En prod, l'infra le pose sur le
  déploiement avec le CIDR des pods Envoy Gateway. Défaut `127.0.0.1` : en-tête ignoré,
  `ip` = adresse du pair.

## TLS

Le serveur uvicorn lit ses options `UVICORN_*` (click `auto_envvar_prefix`) : TLS activable sans changer l'image via
`UVICORN_SSL_CERTFILE` et `UVICORN_SSL_KEYFILE` ; mTLS en ajoutant `UVICORN_SSL_CA_CERTS` et `UVICORN_SSL_CERT_REQS`.
Le code n'impose aucun TLS ni certificat client ; avec `UVICORN_SSL_CERT_REQS` (mTLS), les sondes `/health*` y sont soumises aussi.

## Développement

```bash
just install          # uv sync
cp .env.example .env   # renseigner DBT_* / REDIS_URL
just dev               # http://localhost:8081
just test              # pytest
```

## État de la migration

> **Règle d'architecture** : l'API ne lit **que la zone `zone_exposed`**. Les données de
> référence dont elle a besoin (périmètres, campagnes) sont projetées dans l'exposé par des
> modèles dbt dédiés (`zone_exposed.observatory_perimeters`, `zone_exposed.campaigns`) — ce sont ces
> modèles qui lisent `zone_trusted`/`zone_raw`, jamais l'API.

- [x] Squelette FastAPI + cache + fenêtre de publication
- [x] Modèles dbt `zone_exposed.{location, observatory_perimeters, campaigns, aires_covoiturage}` — validés sur prod
- [x] `GET /v3/observatory/location`, `campaigns`, `last-record`
- [x] `GET /v3/observatory/territories/search` — autocomplete de territoires
      (modèle `zone_exposed.observatory_search_territories` + index GIN trigram,
      insensible aux accents ; remplace l'index Meilisearch `geo`)
- [x] **Endpoints agrégés** : `flux`, `best-flux`, `evol-flux`, `incentive`,
      `occupation`, `best-territories`, `evol-occupation`, `journeys-by-hours`,
      `journeys-by-distances`, `keyfigures`, `aires-covoiturage`
      (code + tests ; validation données au fil de la matérialisation de l'exposé).
      `flux` et `keyfigures` portent `trips` (trajets conducteurs). `flux` porte `car_workers`, actifs INSEE allant travailler en voiture sur la liaison
      (`zone_exposed.observatory_mobpro_od` ; AOM régionales selon la règle aomreg des trajets ;
      null en observe=custom, les territoires personnalisés n'étant jamais comparés entre eux)
- [x] **Comportements** (vue Territoire V2, grain mois) : `behaviour` (indicateurs du mois,
      une ligne par rôle), `evol-behaviour` (série mensuelle d'un rôle, arrêtée au mois
      choisi `year`/`month` et bornée par la publication), `cohorts` (cohortes des 12 mois avant le mois choisi, EPCI et au-delà,
      k = 1, 3, 6, 12) sur
      `zone_exposed.{behaviour,cohorts}_month`
- [x] **Contrôle des trajets** : `control`, trajets reçus et écartés (fraude, anomalie, CGU) et
      incitations évitées, au national par année complète publiée (décembre publié ;
      `zone_exposed.observatory_control_year`).
      Jamais par territoire : un opérateur y fait souvent l'essentiel des trajets.
- [x] **Carte des flux par tronçon** : `edge-flows/{z}/{x}/{y}.mvt?year&month` (month absent =
      année), tuile vectorielle gzippée (couche `edge_flows`, attribut `flow_class` de 1 à 6)
      générée par PostGIS sur `zone_exposed.edge_flows_map`. Classe minimale selon le zoom
      (4 jusqu'au z5, 3 aux z6-7, 2 aux z8-9, toutes au-delà), géométrie simplifiée au pixel.
      Cache Redis versionné sans copie STALE, tuiles vides non cachées ; période non publiée ->
      tuile vide ; zoom 0 à 14.
- [x] **Territoires d'une maille** : `perimeters/{z}/{x}/{y}.mvt?type=com|epci|aom|dep|reg`, tuile
      vectorielle gzippée (couche `perimeters`, attribut `code`) des polygones du dernier millésime de
      `zone_trusted.perimeters_agg`, reprojetés en 3857 et simplifiés au pixel. Fond des choroplèthes :
      le front colorie avec ses propres données, jointes sur le code. Même cache que `edge-flows` ;
      type inconnu -> 422 ; zoom 0 à 14.
- [x] **Contour d'un territoire** : `territory/contour?code&type`, géométrie GeoJSON du dernier
      millésime lue sur la vue `zone_exposed.observatory_territory_contours` (union des
      `geom_simple` des communes) ; 404 si inconnu.
- [x] **Comparaison** : `compare?code&type&year&month|trimester|semester`, le territoire puis
      ses références (commune : EPCI, AOM, département, France ; EPCI : AOM, département,
      France ; AOM : département, région, France ; département : région, France ; région et
      territoire personnalisé : France). Chaque entrée : libellé, `label`, population totale
      au dernier millésime, `keyfigures` de la période, au mois `behaviour` tous rôles, et
      `mobpro` (actifs INSEE résidents, en voiture, part en voiture ; custom compris).
      L'AOM n'est gardée que si elle est plus peuplée que l'EPCI ; « Région
      (AOM) » pour les 13 régions AOM (liste de codes, `REGIONAL_AOM`), « AOM principale »
      quand elle ne couvre pas tout l'EPCI. 404 si inconnu.
- [ ] Repointage `app-observatory` puis décommission du service Deno
      (sélection de territoire repointée sur `/observatory/territories/search` ;
      la recherche de contenu du `SearchBar` reste sur Meilisearch, cf. #3358)

> **Note prod** : les endpoints agrégés lisent `zone_exposed.{od,occupation,distribution,
> incentive,users}_*`, matérialisés par le pipeline dbt (`dbt run --select aggregated exposed`).
> La parité des flux a été validée à ~91 % (région/dép) et 100 % (commune) contre l'API en
> ligne au grain agrégé ; les endpoints reproduisent cette donnée.

### Limites connues (endpoints agrégés)

- **`direction`** : les modèles exposés `occupation`/`incentive`/`users` viennent de
  `territory_month_*_both` → **direction `both` uniquement**. Le filtre `direction=from|to`
  du legacy est ignoré (émis en dur `both`). `distribution` a bien la dimension direction.
- **`keyfigures`** : recomposition (od + occupation + users + behaviour), direction `both` —
  pas de modèle exposé dédié. `new_users` = primo tous rôles (somme des mois de la période,
  sans double compte conducteur + passager).
- **`occupation`, `best-territories`** : `pop` = population du territoire au dernier millésime
  (colonne de `occupation_*`), pour les ratios par habitant calculés par le front.
  `occupation` porte aussi `trips` (trajets conducteurs) et `car_workers` (actifs résidents
  allant travailler en voiture, `zone_exposed.observatory_mobpro_territory`) pour l'équivalent navetteurs.
- **Comportements** : grain mois seulement (pas de trimestre ni d'année) ; pas de cohortes
  pour les communes ; secret statistique à la commune seulement (dès qu'un rôle compte moins de
  10 usagers actifs, le détail par usager est `null` pour les trois rôles), aucun à partir de l'EPCI (décision du 2026-12-08).
- **`evol-flux` indic `has_incentive`** : absent de `od_*` → retombe sur `journeys`.
- **Libellés EPCI/AOM** : forme IGN 2025 abrégée, différente du legacy (décision équipe en
  cours) — voir la tâche Notion dédiée.
