# API - Documentation Technique

Backend du Registre de Preuve de Covoiturage. API REST fournissant les services d'authentification, gestion des utilisateurs, territoires, opérateurs et exports.

Versions déployées : releases stables en demo et production, préreleases `-rc.N` (branche `next`) en demo seulement. Voir [Versions](../README.md#versions).

## Ownership

| Rôle               | Personne | Contact      |
| ------------------- | -------- | ------------ |
| Tech Lead / Expert | [Nom]    | [Slack/Email] |
| Backup             | [Nom]    | [Slack/Email] |
| Product Owner      | [Nom]    | [Slack/Email] |

> **Note** : Le Tech Lead est la personne référente pour les questions techniques sur ce projet. Le Backup peut répondre en son absence.

## Stack Technique

| Élément         | Technologie                    |
| --------------- | ------------------------------ |
| Runtime         | Node 26 (TypeScript natif) ; Deno jusqu'à la bascule |
| Framework       | Express.js + ILOS (IoC custom) |
| Base de données | PostgreSQL                     |
| Cache           | Redis                          |
| Auth            | JWT, ProConnect, Dex (OAuth)   |
| Email           | Brevo API (templates)          |
| Stockage        | S3 (Scaleway)                  |
| Monitoring      | Sentry, Prometheus             |

## Structure du Projet

```
src/
├── ilos/                     # Framework core (IoC, transports)
│   ├── core/                 # Kernel, conteneur IoC
│   ├── connection-postgres/  # DB connection (node-postgres `pg`)
│   └── connection-redis/     # Cache connection
├── pdc/                      # Application principale
│   ├── proxy/                # HTTP transport, routing Express
│   │   ├── bootstrap.ts      # Point d'entrée
│   │   ├── HttpTransport.ts  # Middlewares & routes
│   │   └── Kernel.ts         # Composition services
│   ├── services/             # Modules métier
│   │   ├── auth/             # Authentification
│   │   ├── dashboard/        # Users, operators, territories
│   │   ├── export/           # Export données
│   │   ├── policy/           # Politiques incitation
│   │   ├── acquisition/      # Capture trajets
│   │   ├── operator/         # Gestion opérateurs
│   │   ├── territory/        # Gestion territoires
│   │   ├── apdf/             # Rapports APDF
│   │   └── honor/            # Génération certificats PDF
│   ├── providers/            # Utilitaires partagés
│   │   ├── notification/     # Mail transporter
│   │   ├── token/            # JWT provider
│   │   └── storage/          # S3 storage
│   └── middlewares/          # Express middlewares
├── db/                       # Base de données
│   ├── migrations/           # Migrations SQL
│   ├── migrator/             # Migrateurs (hors runtime API)
│   ├── seeds/                # Données de test (comptes, territoires, geo.csv)
│   ├── fake/                 # Fausses données : local, recette, pentest (hors runtime API)
│   └── geo/                  # Données géographiques
└── lib/                      # Librairies partagées
```

### Imports portables Deno/Node

- Code interne : `import { x } from "#/lib/..."` (`#/*` = `./src/*`, déclaré dans `package.json` et `deno.jsonc`).
- Dépendances : nom réel du package (`"pg"`, `"date-fns/locale"`, `"node:fs"`), versions exactes dans `package.json` (miroir `npm:` dans `deno.jsonc`, vérifié par `just check-pins`). Plus aucun alias `dep:`, pas de `jsr:`.
- Après un rebase : `deno run -A api/scripts/codemods/portable-imports.ts` (ou `node`), `--check` pour vérifier.

### Exécution sous Node (préparation)

Le runtime reste Deno ; la chaîne Node 26 cohabite (`package.json`, `package-lock.json`, `.npmrc`, `tsconfig.json`). Deno ignore `node_modules` (`"nodeModulesDir": "none"`) mais lit `package.json` : `deno.lock` doit être régénéré (`deno install --frozen=false`) à chaque changement de dépendance npm.

- Outillage : `nix develop .#api-node`, puis `just node-install`, `just node-typecheck`, `just check-erasable` (syntaxe refusée par la suppression des types : enum, propriétés de paramètre, décorateurs), `just check-pins`, `just node-audit`. Lancement sous Node : `just serve-node`, `just api-node <commande>`, `just migrate-node`. Image : `docker/api-node/Dockerfile` ; `just migrate` y tourne sous Node (Deno absent), CA PostgreSQL via `APP_POSTGRES_CA_PATH` ou `APP_POSTGRES_CA`.
- Syntaxe : pas de décorateur (ILOS : `static readonly ilos = handler({...})` et `static readonly inject = [...] as const`), pas d'`enum` (objets `as const`), pas de propriété de paramètre, `import type` pour les types.
- Node 26.15.0 minimum en local (`engines` + `engine-strict`), image en 26.15.1 (correctif de sécurité), TypeScript 7 (`tsc` natif) en `noEmit` : Node exécute le TypeScript par suppression des types (`erasableSyntaxOnly`), sans build.
- `.npmrc` : `ignore-scripts`, `save-exact`, `allow-git=none`, `engine-strict`, `audit-level=high`, `min-release-age=7` (jours, npm >= 11.10).
- Options d'exécution prévues, toutes vérifiées sur Node 26.15.0 :
  - `NODE_OPTIONS="--disable-proto=throw --max-old-space-size-percentage=70"` : `__proto__` lève `ERR_PROTO_ACCESS` ; tas V8 = 70 % de la mémoire.
  - `--disallow-code-generation-from-strings` (`eval` et `new Function` lèvent `EvalError`) : à évaluer avec les dépendances (ajv).
  - Permission model à évaluer : `node --permission --allow-fs-read=<src,node_modules,certs> --allow-fs-write=/tmp --allow-net`. `--allow-net` est expérimental (avertissement au démarrage) ; `child_process`, `worker`, `addons` restent refusés sans `--allow-*` dédié. `--permission-audit` journalise sans bloquer, utile pour établir la liste.
  - `NODE_COMPILE_CACHE=<dir inscriptible>` : cache de compilation, créé au premier lancement.
  - `TZ=UTC`.

## Version de Node

Source de vérité : `FROM node:<version>-slim@sha256:...` de `docker/api-node/Dockerfile` (les deux stages identiques).

- CI : le job `(api) node toolchain` lit cette version (`api/scripts/node-version.ts`) pour `setup-node` et vérifie que `engines.node` est du même major, borne basse <= version du Dockerfile (`just node-version-check`).
- Dev : `nix develop .#api-node` (nixpkgs `nodejs_26`) ; le shell avertit si le major diverge du Dockerfile. Suivre les correctifs avec `nix flake update nixpkgs`.
- CVE Node : Dependabot (écosystème `docker`, sans cooldown pour la sécurité) ouvre une PR sur le Dockerfile, la CI suit automatiquement, merge puis release. Relever `engines.node` seulement si le correctif est requis à l'exécution.

## Installation & Lancement

### Prérequis

- Node 26.15.0 (devShell `nix develop .#api-node`) et Deno (runtime et tests jusqu'à la bascule)
- Docker & Docker Compose
- Just (task runner)

### Commandes

```bash
# Démarrer les containers (postgres, redis, s3)
just dc up

# Lancer les migrations
just migrate

# Seeder les données de test
# (deux territoires : Ile-De-France-Mobilité et Metropole de Lyon ;
#  multi-territory@example.com porte les deux, pour tester le multi-périmètre)
just seed

# Lancer le serveur API
just serve              # Production
just watch              # Dev avec auto-reload

# Tests
just test-unit
just test-integration
just test-e2e

# Tests contre les API externes (geo.api.gouv.fr, BAN), ignorés par défaut
APP_TEST_EXTERNAL_API=true deno test -A src/pdc/providers/geo/tests/Etalab*.integration.spec.ts

# Accès base de données
just db                 # Shell pgcli

# Arrêter les services
just stop
```

### Fausses données (local, recette, pentest)

`just fake-generate` remplit une base migrée d'un jeu de données 100 % fictif (code : `src/db/fake/`), construit sur
le générateur de `src/db/synthetic/`. Déterministe : même graine, même échelle et même date (`--date`, défaut
2026-12-01), mêmes données. Rejouable sans doublon ; `--reset` purge d'abord tout ce qui porte un marqueur fictif
(SIREN `000009…`, e-mails `@rpc-fake.example.com`, employeur `Entreprise fictive …`).

```bash
just fake-generate --seed 42 --scale small            # small | medium | large
just fake-generate --seed 42 --scale medium --reset --dex
```

| Échelle | Opérateurs | Territoires | Mois | Trajets | Attestations |
| ------- | ---------- | ----------- | ---- | ------- | ------------ |
| small   | 2          | 2           | 3    | 322     | 30           |
| medium  | 4          | 3           | 6    | 7 233   | 300          |
| large   | 6          | 4           | 12   | 144 044 | 3 000        |

Contenu : communes du jeu de test (`seeds/geo.csv`) recopiées en millésime 2026 si la base n'a pas de vraie
géographie, entreprises et opérateurs (SIRET valides et fictifs), territoires et périmètres, un utilisateur par rôle
(dont un multi-territoire), campagnes `covoit_idfm_2026`, `ecov_idfm_2026` (petit budget, plafond atteint),
`grand_chatellerault_2025` (terminée) et `_2026`, `rennes_2025` (hors zone, aucun trajet éligible), trajets de statuts
variés et cas limites (`fake-edge-*` : bornes de distance, passager mineur, fin de mois, déclaration tardive,
`terms_violation_error`, `received`, `failed`), attestations sur l'honneur et demandes d'export (fichiers absents du
bucket). Les handlers ne reconnaissent un opérateur qu'à son UUID : les opérateurs fictifs empruntent ceux
d'`OperatorsEnum`.

Garde-fou : `APP_ENV` parmi `local`, `test`, `dev`, `pentest`, `recette` (refus sinon, ou s'il n'est pas défini) ;
refus si `NODE_ENV=production` (image de prod, qui n'embarque ni `src/db/fake` ni les seeds) ; refus si l'hôte PostgreSQL
(ou Dex avec `--dex`) n'est pas local (`localhost`, `127.0.0.1`, `::1`, `postgres`, `dex`) sauf `--allow-host <hôte>`.

Identifiants générés, affichés en fin de commande : `registre.admin`, `registre.agent`, `<opérateur>.admin|agent`
(`alpha`, `beta`…), `<territoire>.admin|agent` (`plateau`, `rhone`…) et `plateau.demo`, tous en
`@rpc-fake.example.com`, `login_siret` = SIRET de leur entité. Avec `--dex`, chaque opérateur reçoit des clés d'API
(`auth.credentials` + Dex local) ; le secret, tiré au hasard, n'est affiché qu'à la création.

Ensuite :

```bash
APP_REQUEST_TIMEOUT=0 just api campaign:apply -f 2026-09-01 -t 2026-12-01
APP_REQUEST_TIMEOUT=0 just api campaign:finalize -f 2026-09-01 -t 2026-12-01
APP_APDF_S3_UPLOAD_ENABLED=false just api apdf:export -c <policy_id> -s 2026-11-01 -e 2026-12-01
```

### Mesures de performance (local, hors CI)

`scripts/bench/` : API sur l'image Node (`docker/api-node`) limitée comme en production (1 CPU, 512 Mo), sonde
préchargée (`probe.ts` : une ligne JSON par seconde sur stderr, RSS, tas, lag de la boucle d'événements, attente et
détention des connexions du pool PG) et charge HTTP en boucle ouverte sans dépendance (`load.ts`). Prérequis : stack
e2e démarrée, fausses données avec `--dex`.

```bash
just bench-up                                    # reconstruit l'image et démarre l'API limitée
BENCH_ACCESS_KEY=… BENCH_SECRET_KEY=… just bench-http create --rates 10,50,100,200 --duration 20
BENCH_EMAIL=… BENCH_PASSWORD=… just bench-http get:/v3/dashboard/users   # cookie de session (APP_ENABLE_TEST_AUTH)
just bench-cmd campaign:apply -f 2025-12-01 -t 2026-12-02   # profil CPU dans $BENCH_PROF_DIR (/tmp/rpc-bench)
just bench-profile /tmp/rpc-bench/CPU.*.cpuprofile         # temps propre : idle (attente SQL), engine, pg, GC…
```

Scénarios HTTP : `create`, `status`, `list`, `patch`, `cancel` (trajets créés au préalable, `--seed`), `get:<chemin>`,
`post:<chemin>` (corps `BENCH_BODY`). Latences comptées depuis l'heure d'émission prévue ; au-delà de
`BENCH_MAX_INFLIGHT` (512), les requêtes sont comptées `dropped`. La stack locale relève le plafond de
`rl-acquisition` (`APP_RATE_LIMIT_MAX_FACTOR`).

## Commandes API (dans le container)

L'API expose des commandes CLI accessibles via `just api <command>`. Pour lister toutes les commandes disponibles :

```bash
just api list
```

Commandes principales :

| Commande | Description |
| --- | --- |
| `just api http $PORT` | Démarrer le serveur HTTP |
| `just api export:create` | Créer une demande d'export |
| `just api campaign:apply` | Appliquer les règles de campagne |
| `just api campaign:finalize` | Finaliser les règles stateful |
| `just api campaign:sync` | Synchroniser les sommes d'incitation |
| `just api campaign:compact-metas [--horizon-days 62 \| --before YYYY-MM-DD] [--policy ID] [--dry-run]` | Compacter `policy.policy_metas` (versions intermédiaires, jours clos) |
| `just api apdf:export` | Exporter les APDF |
| `just api territory:perimeter <action> -t <territory_id> [type:code...]` | Périmètre versionné d'un territoire (voir ci-dessous) |
| `just api acquisition:geo` | Traiter le géocodage des acquisitions |
| `just api company:fetch <siret>` | Récupérer les données entreprise (INSEE SIRENE) |
| `just api journey:status <op_id> <journey_id>` | Vérifier le statut d'un trajet |
| `just api user:unlink-proconnect --email <e-mail>` | Délier un compte de son identité ProConnect |
| `just api user:reencrypt [--batch 500] [--dry-run]` | Chiffrer les données des comptes à la version de clé courante (migration et rotation, voir « Clés de chiffrement des comptes ») |

`campaign:apply` et `campaign:finalize` sortent en code 1 en cas d'erreur. `campaign:apply` traite toutes les campagnes
avant d'échouer si l'une d'elles, ou l'évaluation d'un trajet, est en erreur.

### Périmètre des territoires (`territory.territory_perimeters`)

Un territoire (`territory.territory_group`) tire son périmètre soit de ses sélecteurs (territoire standard, suit les
millésimes), soit de versions datées de listes d'`arr` (territoire custom ou qui évolue, ajout seul). Pour une date, la
version retenue est la plus haute dont `[valid_from, valid_to)` contient cette date ; sans version, on se replie sur
les sélecteurs. Toutes les lectures passent par `territory.get_arr(territory_id, date)` et
`territory.get_arr_range(territory_id, from, to)`.

Le périmètre de calcul d'une campagne est celui de son territoire propriétaire (`policies.territory_id`) à la date du
trajet. Codes `type:code` avec `type` ∈ `arr|com|epci|aom|dep|reg`, résolus par `geo.get_arr_by_selectors` sur tous
les millésimes chargés.

```bash
just api territory:perimeter create   -n "SCoT Mont Blanc" [-s <siret>] epci:200000172 epci:200023372 [-f 2019-01-01]
just api territory:perimeter show     -t 57 [--at 2026-07-01]
just api territory:perimeter history  -t 57
just api territory:perimeter add      -t 57 epci:200069730 [-f 2026-01-01] [--to 2027-01-01]
just api territory:perimeter remove   -t 57 com:74056
just api territory:perimeter set      -t 57 epci:200000172 com:74056
just api territory:perimeter rollback -t 57 --to-version 1
just api territory:perimeter remap    (-t 57 | --all) [-f 2027-03-01]
```

`create` crée le territoire (`company_id` résolu depuis `-s`, sinon NULL) et sa version 1, valable par défaut à partir
du 2019-01-01. `add`/`remove`/`set`/`rollback` partent du périmètre en vigueur à `--from` (défaut : maintenant),
sélecteurs compris pour un territoire standard. La commande affiche le diff puis demande confirmation ; hors TTY,
`--yes` est obligatoire, `--dry-run` n'écrit rien. Les incitations déjà calculées ne sont pas recalculées : la commande
liste les campagnes du territoire, relancer `campaign:apply --override` sur la période.

Les `arr` stockés sont figés : après le chargement d'un nouveau millésime, lancer `remap --all`. Il ajoute aux
versions en vigueur, à partir de `--from` (défaut : maintenant), les codes issus de fusions ou scissions
(`geo.com_evolution`). Les territoires sans version suivent les millésimes via leurs sélecteurs.

### Simulation d'une campagne (`campaign:apply --dry-run`)

Rejoue `campaign:apply --override` puis `campaign:finalize` en mémoire, sans rien écrire en base (ni incitations,
ni `policy_metas`, ni `incentive_sum`, ni statut des campagnes, ni périmètre) : un compte PostgreSQL en lecture seule suffit.

```bash
just api campaign:apply -c 1115 -f 2026-01-01 -t 2026-11-23 --dry-run --out /tmp/sim.csv [--perimeter reg:76]
```

- Une seule campagne (`-c`) et `--out` sont obligatoires. Tous les trajets de la période sont évalués, y compris ceux
  qui ont déjà une incitation.
- Les compteurs (limites journalières, enveloppe) repartent de zéro : l'étape avec état simule une base purgée.
- `--perimeter` remplace le périmètre du territoire (mêmes codes `type:code` que `territory:perimeter`) pour la
  sélection des trajets et pour le filtre de la campagne.
- CSV, un trajet par ligne, montants en centimes comme dans `policy.incentives`, données pseudonymisées (usage interne, ne pas publier, supprimer après analyse) :
  `operator_id, operator_journey_id, datetime, start_arr, end_arr, distance, current_amount, current_status,
  simulated_stateless_amount, simulated_final_amount, rejection_reason, simulated_final_status`.
  `current_*` : ligne actuelle de la policy en base (vide si aucune). `simulated_final_status` vaut `error` pour les
  trajets annulés ou en échec anomalie/fraude : comme `campaign:finalize`, leur montant n'est pas remis à zéro, à
  exclure des totaux.

### Environnement shadow (`APP_ENV=shadow`)

Copie de la base de production, alimentée par le rejeu des requêtes d'acquisition reçues en production, pour comparer
les incitations calculées par deux versions de l'API. Mêmes gardes qu'en production (TLS PostgreSQL obligatoire,
`APP_POSTGRES_INSECURE` refusé, cookie `secure`, facteur de limitation ignoré sur l'authentification, seeds, fausses
données et login de test refusés), sans aucune sortie :

- Brevo n'est pas requis et aucun e-mail ne part, même configuré ;
- Dex, ProConnect, S3, Sentry et datalake peuvent être absents : l'API et le migrator démarrent, les routes qui en
  dépendent répondent 503 (jetons opérateur, connexion, exports, APDF).

Variables :

| Variable | Rôle |
| --- | --- |
| `APP_ENV=shadow` | obligatoire pour `shadow:replay` et `shadow:compare` |
| `APP_POSTGRES_URL`, `APP_POSTGRES_CA_PATH` | base shadow |
| `APP_REDIS_URL`, `APP_REDIS_CA_PATH` | Redis (toujours requis) |
| `APP_SESSION_SECRET`, `APP_ROUTECACHE_AUTHTOKEN` | toujours requis (valeurs propres à l'environnement) |
| `OSRM_URL` | calcul de routes |
| `SHADOW_SOURCE_POSTGRES_URL` | base de référence, lue en lecture seule (`carpool_v2.requests`, `policy.incentives`) |
| `SHADOW_SOURCE_POSTGRES_CA_PATH` | CA de la base de référence : certificat et nom d'hôte vérifiés ; sans CA, `sslmode` requis |

Commandes (image Node) :

```bash
# 1. Rejeu des requêtes reçues depuis l'instantané, dans l'ordre (created_at, _id)
just api-node shadow:replay --from 2026-12-12T10:35:00Z [--to <date-heure>] [--rate 200] [--dry-run]
# 2. Géocodage des trajets rejoués
just api-node acquisition:geo -l -a 2026-12-12T10:35:00Z -u <fin>
# 3. Calcul des incitations, un jour après l'autre, à l'heure du traitement de production
just api-node campaign:apply --now 2026-12-13T03:00:00+01:00
# 4. Finalisation à la même horloge
just api-node campaign:finalize --now 2026-12-13T04:00:00+01:00
# 5. Comparaison avec la production (dates de départ des trajets)
just api-node shadow:compare --from 2026-12-01T00:00:00+01:00 --to 2027-01-01T00:00:00+01:00 --out /tmp/ecarts.csv
```

- `shadow:replay` passe chaque requête par le service d'acquisition (création, mise à jour, annulation), avec
  l'opérateur et la version d'API de la ligne d'origine, sans jeton. La date de réception d'origine est conservée
  (`created_at` du trajet et de la requête, statut à la création) : les contrôles des CGU (`expired`, etc.) donnent le
  même résultat qu'en production. Idempotent : une requête déjà présente (même opérateur, trajet et `created_at`) est
  sautée, un trajet déjà enregistré compte comme doublon (409) ; relancer avec le même `--from` reprend là où le
  rejeu s'est arrêté. Les compteurs (dont `duplicate`) valent pour une exécution, pas pour le rejeu cumulé. Une erreur
  technique arrête la commande. Refus si la base source et la base shadow sont la même base. Journal : compteurs
  seulement.
- `--now` (date-heure ISO 8601) remplace l'horloge de `campaign:apply` (fenêtre par défaut J-7 → J, fin des campagnes
  échues) et de `campaign:finalize` (borne J-2, reprise depuis le plus ancien brouillon de moins d'un an). Sans
  `--now`, comportement inchangé.
- `shadow:compare` rapproche `policy.incentives` par `(operator_id, operator_journey_id, policy_id)` sur la date de
  départ du trajet (`datetime` de l'incitation), par tranches de 24 h. CSV (0600) des seuls écarts :
  `operator_id, operator_journey_id, policy_id, start_datetime, prod_amount, shadow_amount, prod_status,
  shadow_status, diff_kind` (`missing_prod`, `missing_shadow`, `amount`, `status`) ; totaux sur la sortie standard.
  Un texte commençant par `=`, `+`, `-`, `@`, une tabulation ou un retour chariot est préfixé d'une apostrophe.
- Limites connues : portent l'heure du rejeu, pas celle de la production, `carpool_v2.status.updated_at` dès qu'un
  statut existant est modifié (trigger `touch_updated_at`) et `carpool_v2.terms_violation_error_labels.created_at`.

## Configuration

### Variables d'environnement

Copier `.env.example` vers `.env` et configurer les valeurs.

> Le fichier `.env` est ignoré par git et ne doit pas être commité.

#### Application

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `NODE_ENV` | Non | `local` | Environnement Node.js |
| `APP_ENV` | Non | `${NODE_ENV}` | Environnement applicatif (`local`, `dev`, `staging`, `production`). Contrôle la sécurité des cookies de session, l'accès au listing RPC, le filtrage des actions par environnement |
| `APP_MAINTENANCE` | Non | `false` | Active le mode maintenance (HTTP 503 sur toutes les requêtes du port public ; les sondes de `HEALTH_PORT` restent à 200) |
| `PORT` | Non | `8080` | Port du serveur HTTP |
| `HEALTH_PORT` | Non | `8081` | Port interne des sondes Kubernetes, à ne jamais exposer (Service, HTTPRoute). Seul accès à la santé : `PORT` ne sert plus `/health` |
| `APP_FEATURE_EXTERNAL_CAMPAIGNS` | Non | `false` | Active les campagnes déclarées (`/external-campaign(s)`, 7 routes : liste, création, modification, suppression, validation, refus, publication). Éteint : 404 « Fonctionnalité indisponible » avant tout accès base. Clé d'API opérateur : seulement en `/v3.6` et après (404 sinon) ; l'espace partenaires reste en `/v3` |
| `APP_API_VERSIONS` | Non | `3.3.0,3.4.0` | Versions d'API servies, séparées par des virgules. Ouvre les versions en recette (démo : `3.3.0,3.4.0,3.5.0,3.6.0`). Les durcissements des trajets de la v3.5 valent aussi pour la v3.6 |
| `APP_VERSION` | Non | ISO timestamp | Version de l'application, utilisée dans les tags Sentry et les logs de démarrage |
| `APP_LOG_LEVEL` | Non | `INFO` | Niveau de log (`DEBUG`, `INFO`, `WARN`, `ERROR`). Les écritures passant par le Kernel sont tracées en `INFO` avec le préfixe `[audit]` (identifiants pseudonymes de l'acteur et des ressources uniquement, ni e-mail, ni nom, ni téléphone) |

Format des logs : `[tag] étape clé=valeur` via `taggedLogger("[tag]")` (`src/lib/logger/tagged.ts`). Tags : `[audit]`, `[http]`, `[kernel]`, `[pg]`, `[cache]`, `[session]`, `[proconnect]`, `[dex]`, `[campaign]`, `[apdf]`, `[export]`, `[geo]`, `[boot]`… Les valeurs sont filtrées et tronquées ; sur les chemins de requête, une erreur est notée `error=<Classe:code>` (`errorCode(e)`), jamais par son message. `session=` est une empreinte de la session, stable du login au logout.

Journal d'accès : une ligne `INFO` par requête HTTP, à la fin de la réponse, dans tous les environnements (`src/pdc/proxy/middlewares/accessLogMiddleware.ts`). Message `[access]`, champs dans `args` : `ip` (`req.ip`, comme le limiteur de débit), `request_id` (`X-Request-Id` du proxy), `method`, `route` (chemin réel filtré et borné, sans query string), `route_pattern` (motif Express, si une route a répondu), `api_version`, `status`, `duration_ms`, `sub` et `role` si authentifié (`user:<_id>` ou `operator:<operator_id>`), `pentest_id` si l'en-tête `X-Pentest-Id` est présent. Ni query string, ni corps, ni cookie, ni jeton. Les sondes de `HEALTH_PORT` n'y passent pas.

Sondes (`src/pdc/proxy/helpers/healthServer.ts`) : serveur HTTP nu sur `HEALTH_PORT`, démarré avec le transport `http` (pas par les commandes CLI), sans middleware, session, Redis ni limite de débit, ni jeton. `GET /health/live` → 200 tant que le processus répond (liveness, aucune dépendance). `GET /health/ready` → 200, ou 503 après `SIGTERM` ou si Postgres ne répond pas à `SELECT 1` en 500 ms (readiness ; Redis non vérifié, le mode maintenance non plus). Corps `{"status":"ok"}` ou `{"status":"error"}`, détail au journal `[health]`. Toute autre route : 404.

#### URLs des services

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `APP_API_URL` | Non | `http://localhost:8080` | URL du backend |
| `APP_APP_URL` | Non | `http://localhost:4200` | URL du frontend. Utilisée pour le CORS et les redirections |
| `APP_CERT_URL` | Non | `http://localhost:4200` | URL du générateur d'attestations d'honneur. Utilisée pour le CORS sur `/honor` |

Requêtes POST/PUT/PATCH/DELETE avec le cookie de session et sans `Authorization`
(`src/pdc/proxy/middlewares/originGuard.ts`) : corps JSON seulement (415 sinon) et en-tête `Origin` présent et parmi
les origines CORS (`APP_APP_URL`, `APP_CORS`), 403 sinon. Les clients `Bearer` et les appels sans cookie ne sont pas
concernés : leurs formulaires restent lus (ex. `POST /auth/access_token` en form-urlencoded).

#### Sécurité & Authentification

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `APP_RATE_LIMIT_MAX_FACTOR` | Non | `1` | Multiplicateur des limites de requêtes. `0` = désactivé. Sans effet sur les limiteurs d'authentification en `production` et `demo` |
| `APP_SENTRY_DSN` | Non | `""` | DSN privé Sentry pour le reporting d'erreurs. Vide = Sentry désactivé |
| `APP_SENTRY_ENV` | Non | `${NODE_ENV}` | Environnement Sentry pour filtrer les erreurs |

#### Base de données

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `APP_POSTGRES_URL` | **Oui** | `postgresql://postgres:postgres@postgres:5432/local` | Connection string PostgreSQL |
| `APP_REDIS_URL` | **Oui** | `redis://redis:6379` | Connection string Redis (sessions, rate limiting, cache) |

> PostgreSQL : TLS via `APP_POSTGRES_CA` (ou `APP_POSTGRES_CA_PATH`), vérification complète (CA + IP/nom de l'hôte, `sslmode` du DSN ignoré). Sans CA, un `sslmode` dans le DSN vérifie contre les racines système ; sans CA, `sslmode` ni `APP_POSTGRES_INSECURE`, refus de démarrer. `APP_POSTGRES_INSECURE=true` est réservé au dev (défaut de la stack compose : connexion en clair, ou sans vérification du certificat si le DSN porte un `sslmode`) et refusé en production/démo. Pool unique : `APP_POSTGRES_POOL_SIZE` (13 par défaut, somme des deux anciens pools), 3 connexions gardées au repos, les autres fermées après 10 s d'inactivité. `APP_POSTGRES_TIMEOUT` (ms, 60 000 par défaut, `0` pour aucun) pose `statement_timeout`, `query_timeout` et `idle_in_transaction_session_timeout`. Une erreur SQL ordinaire rend la connexion au pool ; une erreur de lecture seule (25006) ou de connexion (08, 57P) la remplace. `APP_POSTGRES_DEBUG` n'existe plus. Le process doit tourner en `TZ=UTC` (décodage des `timestamp` sans fuseau).
> Redis : `APP_REDIS_CA`, `APP_REDIS_CERT`, `APP_REDIS_KEY` (et équivalents `_PATH`). Une URL `rediss://` sans CA empêche le démarrage.

#### E-mails (Brevo)

Tous les e-mails transactionnels passent par des templates Brevo (`src/pdc/providers/notification/`, paramètres de chaque template dans son `README.md`).

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `BREVO_API_KEY` | Non | `""` | Clé API Brevo. Vide = rien n'est envoyé, l'envoi est journalisé (local, CI) |
| `BREVO_API_URL` | Non | `https://api.brevo.com/v3/smtp/email` | Endpoint API Brevo |
| `BREVO_TEMPLATE_WELCOME` | Non | `0` | Template de bienvenue (repli : `BREVO_WELCOME_TEMPLATE_ID`) |
| `BREVO_TEMPLATE_PURGE_WARNING` | Non | `0` | Template d'avertissement de suppression de compte inactif |
| `BREVO_TEMPLATE_EXPORT_SUCCESS` | Non | `0` | Template « export disponible » |
| `BREVO_TEMPLATE_EXPORT_ERROR` | Non | `0` | Template « erreur d'export » (créateur) |
| `BREVO_TEMPLATE_EXPORT_SUPPORT` | Non | `0` | Template « erreur d'export » (support) |

Un template sans ID n'est pas envoyé (journalisé). `dashboard:purge-inactive-users` refuse de tourner sans clé API ni `BREVO_TEMPLATE_PURGE_WARNING`, pour ne jamais supprimer un compte non averti.

#### Statistiques de campagne (datalake)

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `DATALAKE_INTERNAL_URL` | Oui (graphs) | `""` | URL interne de `api-datalake` (ex. `http://pdc-datalake-api.<ns>.svc.cluster.local`) |
| `DATALAKE_INTERNAL_KEY` | Oui (graphs) | `""` | Clé envoyée en `Authorization: Bearer` (jamais loguée) |

Les routes `/dashboard/{incentive,operators}/{day,month}` lisent uniquement le datalake (`DatalakeJourneysRepository`). Variables absentes : 503 sans appel réseau (local, CI, démo). Datalake injoignable, lent (5 s) ou en erreur : 503.

#### Stockage S3

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `AWS_BUCKET_APPELS_DE_FONDS_ACCESS_KEY_ID` / `_SECRET_ACCESS_KEY` | Non | — | Paire d'identifiants du bucket `appels-de-fonds` |
| `AWS_BUCKET_EXPORT_ACCESS_KEY_ID` / `_SECRET_ACCESS_KEY` | Non | — | Paire d'identifiants du bucket `export` |
| `AWS_ACCESS_KEY_ID` | Repli | — | Clé d'accès commune, utilisée si la paire du bucket est absente ou incomplète |
| `AWS_SECRET_ACCESS_KEY` | Repli | — | Clé secrète commune (repli, jamais mélangée avec la paire d'un bucket) |
| `AWS_ENDPOINT` | Non | `https://s3.fr-par.scw.cloud` | Endpoint S3 (Scaleway, RustFS, AWS…) |
| `AWS_REGION` | Non | `fr-par` | Région S3 |

> Préfixe de bucket configurable via `AWS_BUCKET_PREFIX`. Override par bucket possible via `AWS_BUCKET_{NAME}_ENDPOINT`.
> Buckets utilisés : `APDF` (`appels-de-fonds`), `Export` (`export`). Au démarrage, le journal indique par bucket la source des identifiants (`bucket` ou `commun`) et le début de la clé d'accès. Sans paire complète (bucket ou commune), l'API refuse de démarrer.

#### OSRM (calcul de routes)

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `OSRM_URL` | Non | `http://localhost:5000` | URL du serveur OSRM pour le calcul distance/durée |

> OSRM tourne sur le cluster Kubernetes. Pour le développement local, lancer `just forward osrm` pour exposer le service sur `localhost:5000` à partir du dépôt de l'infra.

#### Cache de routes (proxy Redis)

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `APP_ROUTECACHE_ENABLED` | Non | `true` | Active le cache de réponses HTTP dans Redis |
| `APP_ROUTECACHE_GZIP_ENABLED` | Non | `true` | Active la compression GZip des payloads en cache |
| `APP_ROUTECACHE_AUTHTOKEN` | Non | — | Token `[a-zA-Z0-9]` pour le flush du cache via `DELETE /cache?prefix=` (header `X-Route-Cache-Auth`) |

#### Export

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `APP_EXPORT_MIN_START` | Non | `63072000000` (2 ans) | Ancienneté max des données exportables (ms depuis maintenant) |
| `APP_EXPORT_MAX_END` | Non | `432000000` (5 jours) | Délai min avant export des données récentes (ms depuis maintenant) |
| `APP_EXPORT_MAX_ACTIVE_PER_USER` | Non | `3` | Exports en attente ou en cours par utilisateur, au-delà la création répond 429 |

#### ProConnect (SSO gouvernemental)

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `PROCONNECT_CLIENT_ID` | **Oui** | — | Client ID OAuth2/OIDC ProConnect |
| `PROCONNECT_CLIENT_SECRET` | **Oui** | — | Client secret OAuth2/OIDC ProConnect |
| `PROCONNECT_BASE_URL` | **Oui** | — | URL de découverte OIDC ProConnect |
| `PROCONNECT_ENABLED` | Non | `true` | `false` désactive la connexion ProConnect |
| `PROCONNECT_REDIRECT_URL` | Non | `${APP_API_URL}/auth/login/callback` | URL de rappel après authentification, déduite de `APP_API_URL` ; à ne poser que pour un montage exotique (même origine obligatoire) |
| `PROCONNECT_LOGOUT_REDIRECT_URL` | Non | `${APP_API_URL}/auth/logout/callback` | URL de rappel après déconnexion, déduite de `APP_API_URL` |
| `PROCONNECT_REQUIRE_MFA` | Non | `true` | Double authentification exigée par défaut (acr `eidas0-mfa`, `eidas1-mfa`, `eidas2`, `eidas3`) ; `false` la désactive explicitement (local, CI) |

Le premier login ProConnect lie le compte à l'identité ProConnect (`auth.users.proconnect_sub`, émetteur dans `proconnect_issuer`) ; ensuite, une identité différente est refusée (audit `auth:proconnect_sub_mismatch`).
Changement d'identité légitime : `just api user:unlink-proconnect --email <e-mail>` remet le lien à NULL (audit `auth:proconnect_unlink`), le login suivant relie le compte.

#### Chiffrement des données des comptes

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `APP_ENCRYPTION_KEYS` | Non | `1:` | Trousseau `version:clé`, séparées par des virgules : `1:,2:<base64 de 32 octets>`. La version 1 est la clé vide (données en clair), toujours implicite ; une clé v1 non vide est refusée. Versions entières de 2 à 32767, sans doublon |
| `APP_ENCRYPTION_KEY_VERSION` | Non (obligatoire dès qu'une clé v2+ est configurée) | `1` | Version utilisée pour écrire, présente dans le trousseau. Explicite (et non « la plus haute ») : tous les pods apprennent une clé avant qu'un seul écrive avec. Le job `user:reencrypt` demande exactement les mêmes deux variables que l'API |

Une configuration invalide empêche le démarrage ; les messages d'erreur ne contiennent jamais de clé. Au démarrage HTTP, l'API refuse aussi de démarrer si la base contient une version de clé absente du trousseau (les numéros sont listés), et journalise une erreur, sans s'arrêter, si la version d'écriture est inférieure à une version stockée (retour arrière). Sans clé, l'e-mail et les noms des comptes sont stockés en clair ; un avertissement est journalisé en production, démo et shadow, que les clés soient absentes ou présentes avec une version d'écriture 1. Les clés viennent des secrets du cluster, injectés en variables d'environnement.

Les données personnelles des comptes (e-mail, prénom, nom) sont dans `auth.user_personal_data` : AES-256-GCM, une sous-clé par usage dérivée par HKDF, version liée à chaque valeur. La recherche par e-mail passe par un index aveugle (HMAC-SHA256 de l'e-mail normalisé). Les colonnes `email`, `firstname` et `lastname` de `auth.users` ne sont plus lues ni écrites par le code ; `user:reencrypt` les vide dès qu'une clé est active. Une migration ultérieure les supprimera.

La recherche des comptes (`dashboard:users`) déchiffre les comptes du périmètre en mémoire : volume de comptes faible, pas d'index texte possible sur des données chiffrées.

##### Clés de chiffrement des comptes

Le job `user:reencrypt` est à lancer une fois après le déploiement de cette version, même sans clé : il copie les comptes créés ou modifiés par d'anciens pods pendant le déploiement (un déclencheur transitoire sur `auth.users` reporte déjà ces écritures ; il sera supprimé avec les colonnes d'origine). À lancer quand le déploiement est terminé : plus aucun pod de la version précédente, plus aucun pod qui écrive avec la version précédente. Relancer ensuite `--dry-run` : `to_reencrypt=0` et `to_copy=0` sont attendus. Le job est idempotent, reprenable et sans danger pendant que l'API tourne ; il lui faut exactement les deux mêmes variables que l'API. La sortie donne le nombre de comptes par version avant et après (`before_vN`, `after_vN`) ; elle est en erreur si un compte n'a pu être traité, reste à une autre version ou garde ses colonnes d'origine, et refuse de tourner avec une version d'écriture inférieure à une version stockée.

Si la sortie journalise `account not processed user_id=N` : la ligne de `auth.user_personal_data` de ce compte est illisible (clé absente du trousseau, donnée altérée) ou son e-mail entre en collision avec un autre compte après normalisation. Retrouver la clé de la version de la ligne (`SELECT key_version FROM auth.user_personal_data WHERE user_id = N`), ou, si la donnée est perdue, supprimer la ligne (le compte ne pourra plus se connecter) ou corriger l'e-mail en doublon, puis relancer le job.

Générer une clé : `openssl rand -base64 32`, à ranger dans le gestionnaire de secrets.

Première activation (v1 vers v2) :

1. Déployer avec `APP_ENCRYPTION_KEYS=1:,2:<clé>` et `APP_ENCRYPTION_KEY_VERSION=1` (explicite), jusqu'à ce que tous les pods connaissent la clé.
2. Passer `APP_ENCRYPTION_KEY_VERSION=2` et redéployer.
3. Lancer le job `user:reencrypt` (essai à blanc : `--dry-run`).
4. Vérifier la sortie : `after_v2` égal au nombre de comptes, plus de `after_v1`.

Rotation (v2 vers v3) : mêmes étapes avec `APP_ENCRYPTION_KEYS=1:,2:<clé 2>,3:<clé 3>`, puis version 3, puis `user:reencrypt`. Retirer l'ancienne clé seulement quand son compteur est à 0 et que les anciennes sauvegardes à pouvoir restaurer ont expiré. `user:reencrypt` refuse de repasser en version 1 si des comptes sont chiffrés (il écrirait en clair).

Limites :

- Perdre une clé rend irrécupérables les données qu'elle protège.
- Tant que la version 1 est dans le trousseau, l'e-mail de connexion est un paramètre SQL en clair (index de la version 1) : il apparaît dans les journaux de requêtes de la base.
- Retour arrière : un compte créé par le nouveau code n'a pas ses colonnes d'origine, il ne peut pas se connecter sur la version précédente ; après le job en version 2, plus aucun compte ne le peut.
- Effacer les données personnelles d'un compte (RGPD) = supprimer sa ligne de `auth.user_personal_data` ET mettre `email`, `firstname` et `lastname` à NULL dans `auth.users`, tant que ces colonnes existent.
- Les anciens dumps et sauvegardes, et les versions mortes des lignes (jusqu'au vacuum), restent en clair jusqu'à expiration.
- Les sessions Redis portent encore l'e-mail.
- Ne protège pas d'une API compromise : elle détient les clés.

#### Dex (authentification opérateurs)

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `DEX_CLIENT_ID` | **Oui** | — | Client ID OAuth2 Dex |
| `DEX_CLIENT_SECRET` | **Oui** | — | Client secret OAuth2 Dex |
| `DEX_BASE_URL` | **Oui** | — | URL du serveur Dex pour la découverte OIDC |
| `DEX_GRPC_HOST` | **Oui** | — | Hostname du serveur gRPC Dex |
| `DEX_GRPC_PORT` | Non | `5557` | Port du serveur gRPC Dex |
| `DEX_JWT_ALGORITHMS` | Non | `RS256` | Algorithmes de signature acceptés pour les jetons Dex, séparés par des virgules |
| `DEX_GRPC_TLS` | Non | `false` | `true` active TLS sur le gRPC Dex ; le nom de `DEX_GRPC_HOST` est vérifié contre le certificat (SAN). `false` : connexion en clair (dev local, e2e) |
| `DEX_GRPC_CA` / `DEX_GRPC_CA_PATH` | Non | racines système | CA (PEM en ligne, ou chemin du fichier ; le fichier l'emporte) qui signe le certificat de Dex. Sans CA, TLS utilise les racines système |
| `DEX_GRPC_CERT` / `DEX_GRPC_CERT_PATH` | Non | — | Certificat client (mTLS), PEM ou chemin. À fournir avec la clé |
| `DEX_GRPC_KEY` / `DEX_GRPC_KEY_PATH` | Non | — | Clé privée client (mTLS), PEM ou chemin. Cert sans clé (ou l'inverse), fichier vide ou illisible : erreur au démarrage |

#### Contact

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `APP_CONTACTFORM_TO` | Non | — | Adresse email destinataire du formulaire de contact du site vitrine |

#### Tests E2E

Login de test (`/auth/test/callback`) : opt-in via `APP_ENABLE_TEST_AUTH`, jamais monté en demo/production.

| Variable | Requis | Défaut | Description |
| --- | --- | --- | --- |
| `APIE2E_API_URL` | Non | `http://localhost:8080` | URL de l'API pour les tests E2E |
| `APIE2E_APP_ORIGIN` | Non | `https://app.covoiturage.test` | `Origin` envoyée avec le cookie de session (doit figurer dans `APP_CORS`) |
| `APP_ENABLE_TEST_AUTH` | Non | `false` | Active la route de login de test `/auth/test/callback` |
| `APIE2E_AUTH_ADMIN_EMAIL` | Si le flag est actif | — | Email du compte admin de test |
| `APIE2E_AUTH_ADMIN_PASSWORD` | Si le flag est actif | — | Mot de passe du compte admin de test |
| `APIE2E_AUTH_OPERATOR_EMAIL` | Si le flag est actif | — | Email du compte opérateur de test |
| `APIE2E_AUTH_OPERATOR_PASSWORD` | Si le flag est actif | — | Mot de passe du compte opérateur de test |
| `APIE2E_AUTH_TERRITORY_EMAIL` | Si le flag est actif | — | Email du compte territoire de test |
| `APIE2E_AUTH_TERRITORY_PASSWORD` | Si le flag est actif | — | Mot de passe du compte territoire de test |

## Architecture API

### Patterns

- **Dependency Injection** : conteneur IoC maison, métadonnées en champs statiques (`static ilos`, `static inject`, voir `src/ilos/common/meta.ts`) ; `scripts/codemods/ilos-static-meta.ts` convertit d'anciens décorateurs
- **RPC + REST Hybride** : JSON-RPC interne, REST externe
- **Service Provider Pattern** : Chaque service = provider + actions + repositories
- **Middleware Chain** : Validation permissions, transformation données

### Format des endpoints

**REST (externe)** : `/v3/{service}/{action}`

```
GET  /v3/dashboard/users
POST /v3/dashboard/user
```

## Sécurité

- JWT pour authentification
- Routes `/v3/*` non publiques : 401 JSON-RPC sans session ni jeton (403 réservé aux droits manquants) ; `/auth/me` relit le compte en base et détruit la session d'un utilisateur supprimé
- CORS configuré par route
- Rate limiting (global + spécifique auth), clé = IP cliente, IPv6 agrégée en /56
- Helmet (headers HTTP)
- Protection XSS

## Fichiers clés

| Fichier                                  | Description                  |
| ---------------------------------------- | ---------------------------- |
| `src/pdc/proxy/HttpTransport.ts`         | Routing & middlewares HTTP   |
| `src/pdc/proxy/Kernel.ts`                | Registration des services    |
| `src/pdc/services/dashboard/actions/`    | Actions CRUD utilisateurs    |
| `src/pdc/providers/notification/`        | Envoi emails                 |
| `justfile`                               | Commandes de développement   |
