# Observatoire national du covoiturage au quotidien

L'Observatoire national du covoiturage au quotidien est une application web permettant de suivre l'évolution des pratiques de covoiturage courte distance en France et d'évaluer l'impact des politiques publiques mises en place par l'État, les collectivités et les entreprises.

**Site de production** : [observatoire.covoiturage.gouv.fr](https://observatoire.covoiturage.gouv.fr/)

## Objectifs

- Suivre l'évolution du covoiturage courte distance à l'échelle nationale et territoriale
- Évaluer l'efficacité des campagnes d'incitation financière
- Fournir des données ouvertes aux collectivités, entreprises et citoyens
- Accompagner l'objectif national de **3 millions de trajets quotidiens** en covoiturage d'ici 2027

## Stack technique

| Catégorie         | Technologie                                                                                      |
| ----------------- | ------------------------------------------------------------------------------------------------ |
| **Framework**     | Next.js 15.1 (App Router)                                                                        |
| **Langage**       | TypeScript 5.7, React 19                                                                         |
| **Design System** | [@codegouvfr/react-dsfr](https://github.com/codegouvfr/react-dsfr) (Système de Design de l'État) |
| **UI**            | Material-UI 6.4, Emotion CSS-in-JS, SASS                                                         |
| **Graphiques**    | Chart.js 4.4, react-chartjs-2                                                                    |
| **Cartographie**  | MapLibre GL 4.7, Deck.gl 9.1, react-map-gl                                                       |
| **Géospatial**    | H3-js (indexation hexagonale), Turf.js                                                           |
| **Contenu**       | MDX (next-mdx-remote), remark/rehype                                                             |
| **Recherche**     | Meilisearch 0.48                                                                                 |
| **Analytics**     | Matomo (@socialgouv/matomo-next)                                                                 |
| **Build**         | Export statique (`output: "export"`)                                                             |

## Structure du projet

```
src/
├── app/                    # Routes Next.js (App Router)
│   ├── page.tsx           # Page d'accueil
│   ├── observatoire/      # Tableaux de bord
│   │   ├── territoire/    # Données par territoire
│   │   ├── campagnes-incitation/  # Suivi des incitations
│   │   └── barometre/     # Baromètre du covoiturage informel
│   ├── actualites/        # Section actualités
│   ├── ressources/        # Ressources documentaires
│   ├── collectivites/     # Pages pour collectivités
│   └── autres-acteurs/    # Employeurs, particuliers, plateformes
├── components/            # Composants React
│   ├── common/            # Composants réutilisables
│   ├── layout/            # Header, Footer, Navigation
│   └── observatoire/      # Composants du tableau de bord
├── config/                # Configuration (CMS, analytics, cartes)
├── context/               # Providers React Context
├── helpers/               # Fonctions utilitaires
├── hooks/                 # Custom hooks React
├── interfaces/            # Types TypeScript
└── styles/                # Styles globaux SCSS
```

## Fonctionnalités principales

### Tableau de bord territorial

Page `/observatoire/territoire/` en sept vues (menu latéral) : Vue d'ensemble, Trajets, Flux, Territoires, Usagers, Incitations, Données & méthode. Identifiants d'URL inchangés (`mois`, `chiffres`, `flux`, `comportements`, …, plus `territoires`) pour garder les liens partagés.

- Périmètres : national, régional, départemental, EPCI, AOM, communal, territoires personnalisés
- État dans l'URL (`code`, `type`, `vue`, `mois`, `periode`, `comparaison`, filtres de vue) : liens partageables, les anciens `?code=…&type=…` restent valides ; voir `src/helpers/territoryUrl.ts`
- Chaque indicateur porte sa variation par rapport à la période précédente ou à la même période n ans avant (deux appels `keyfigures`, écart calculé côté navigateur) ; comparaison par défaut propre à la vue (un an avant pour Comportements, saisonnière) ; couleur verte / rouge sauf pour les indicateurs sans sens bon ou mauvais (`neutral` dans `src/helpers/indicators.ts`)
- Dernier mois affiché : publié 2 jours après sa fin (même règle que `period.published_until` d'api-datalake), ramené au dernier mois de `last-record` (national) si le pipeline a du retard
- Périodes complètes uniquement, depuis janvier 2020 : mois, trimestre, semestre, année
- Chaque indicateur n'a qu'une tuile dans la page (sauf la part de réguliers, aussi dans Usagers où elle suit le public choisi)
- Vue d'ensemble (un mois) : passagers, covoitureurs actifs, personnes par véhicule, part de réguliers (tuiles `keyfigures` + `behaviour`, sources fusionnées dans `KeyFigures`), CO₂ évité en une ligne sans variation ; une courbe sur 24 mois dont on choisit l'indicateur
- Profil comparé en tête de la Vue d'ensemble : 8 indicateurs (passagers et actifs pour 1 000 habitants, personnes par véhicule, réguliers, rétention, incités, distance, durée), territoire et références sur une règle par ligne, tableau dépliable ; route `compare` d'api-datalake, règles dans `src/helpers/compare.ts` (distance et durée comparées à la France seule)
- Ligne de références sous les tuiles comparables (`compare` dans `src/helpers/indicators.ts`), tous publics seulement
- Trajets (mois, trimestre, semestre, année) : distance, durée, part interne ; horaires, distances
- Flux et Territoires (mois, trimestre, semestre, année) : cartes l'une sous l'autre, chargées à l'approche de l'écran, chacune avec sa maille
- Flux :
  - Liaisons (sauf au national) : tableau des 20 plus covoiturées (part des passagers, distance moyenne), carte des arcs derrière « Voir sur la carte » ; maille dans le bloc, gardée dans l'URL (`maille`)
  - Trafic par tronçon de route (tuiles vectorielles `edge-flows` d'api-datalake, calculées au mois et à l'année : un trimestre ou un semestre montre l'année entière, signalé dans la légende), en tête pour la France et une région
- Territoires :
  - Passagers pour 1 000 habitants : choroplèthe, polygones en tuiles vectorielles `perimeters` d'api-datalake coloriés avec `occupation` (passagers et population, jointure sur le code) ; maille EPCI par défaut (commune pour un EPCI, une AOM ou une commune), propre au bloc ; classement dans le tableau dépliable (`src/helpers/perHabitant.ts`)
  - Taux d'occupation et véhicules partagés, maille propre au bloc (non gardée dans l'URL), classement dans le tableau dépliable
  - Densité des départs et arrivées, aires de covoiturage
- Maille par défaut EPCI pour la France et une région, commune en dessous (`defaultMesh`), remise à ce défaut quand on change de territoire
- Usagers (mois seulement, filtre conducteurs / passagers / tous) : part de réguliers, rétention, primo-covoitureurs (premier trajet dans le registre), nouveaux sur le territoire (attractivité) et passagers par conducteur via `behaviour` ; évolution sur 24 mois arrêtée au mois choisi via `evol-behaviour` ; rétention et cohortes (EPCI et au-delà, axe en mois réels) via `cohorts` ; ancienneté en parts des actifs ; détail masqué à la commune sous 10 actifs, signalé sur les tuiles et le graphe
- Incitations (toutes périodes, comparaison) : part de trajets incités (`has_incentive` de `keyfigures`), répartition par financeur
- Chaque carte a son tableau de données dépliable (RGAA), construit au dépliage et paginé par 20 lignes ; boutons de bascule et de téléchargement sous le tableau
- Contour du territoire en pointillé noir sur halo blanc, sur toutes les cartes ; chaque carte est cadrée sur l'emprise du contour, celle de ses données en repli (France, contour en chargement) (`src/helpers/contour.ts`)
- Barre des territoires d'appartenance collante à partir du breakpoint md ; filtres et menu latéral collent dessous (`--territory-levels-height`)
- Couleurs des cartes et légendes dans `src/helpers/palettes.ts` : palettes lisibles par les daltoniens, bleu France en 5 classes de clarté régulière (`MAP_SEQUENTIAL`) et Paul Tol « muted » pour les types (`MAP_CATEGORICAL`, gris clair pour « autres ») ; bleu France pour une couleur unique ; graphiques simples et courbes en couleurs DSFR

### Cartographie avancée

- Cartes vectorielles MapLibre avec tuiles personnalisées
- Visualisation de densité hexagonale H3
- Flux origine-destination
- Aires de covoiturage

### Campagnes d'incitation

- Suivi des campagnes financières par territoire
- Montants distribués et trajets incités
- Évolution dans le temps

### Baromètre du covoiturage informel

- Points de captage routiers (capteurs, enquêtes) sur carte, filtrables par fournisseur de données
- Fiche du point : capteur, périodes de mesure, organisme, caractéristiques
- Contrat : `/observatory/barometer/points` et `/observatory/barometer/measures?id=`, mêmes colonnes que `barometre_points.csv` et `barometre_mesures.csv`
- Graphiques déduits des colonnes remplies : `heure` remplie = comptage horaire (taux par heure), `jour` seul = moyenne par jour de la semaine, aucun des deux = moyenne sur la période (évolution)
- Non référencé dans le menu ; en attendant les routes datalake, la page lit les données VINCI de `public/barometre-fixtures/`

## Installation

```bash
# Installation des dépendances
npm install

# Lancement en développement
npm run dev

# Build de production (export statique)
npm run build
```
src/
├── app/                    # Routes Next.js (App Router)
│   ├── page.tsx           # Page d'accueil
│   ├── observatoire/      # Tableaux de bord
│   │   ├── territoire/    # Données par territoire
│   │   ├── campagnes-incitation/  # Suivi des incitations
│   │   └── barometre/     # Baromètre du covoiturage informel
│   ├── actualites/        # Section actualités
│   ├── ressources/        # Ressources documentaires
│   ├── collectivites/     # Pages pour collectivités
│   └── autres-acteurs/    # Employeurs, particuliers, plateformes
├── components/            # Composants React
│   ├── common/            # Composants réutilisables
│   ├── layout/            # Header, Footer, Navigation
│   └── observatoire/      # Composants du tableau de bord
├── config/                # Configuration (CMS, analytics, cartes)
├── context/               # Providers React Context
├── helpers/               # Fonctions utilitaires
├── hooks/                 # Custom hooks React
├── interfaces/            # Types TypeScript
└── styles/                # Styles globaux SCSS
```

## Fonctionnalités principales

## Variables d'environnement

Copier `.env.example` vers `.env.local` et configurer :

```env
NEXT_PUBLIC_CMS_URL=           # URL du CMS Strapi
NEXT_PUBLIC_MAPTILER_KEY=      # Clé MapTiler pour les fonds de carte
NEXT_PUBLIC_MATOMO_URL=        # URL Matomo (analytics)
NEXT_PUBLIC_MATOMO_SITE_ID=    # ID du site Matomo
```

En environement de développement il est possible d'utiliser les endpoints de production suivants :

```env
NEXT_PUBLIC_CMS_URL=https://cms.covoiturage.beta.gouv.fr
NEXT_PUBLIC_SEARCH_URL=https://search.covoiturage.beta.gouv.fr
NEXT_PUBLIC_DATALAKE_BASE_URL=https://dlk.covoiturage.beta.gouv.fr
```

L'API datalake de production n'autorise que l'origine de l'observatoire (CORS). Avec `npm run dev`, le navigateur appelle donc `/dlk/…`, que le serveur Next relaie vers `NEXT_PUBLIC_DATALAKE_BASE_URL` (voir `next.config.js`). Le build n'est pas concerné.

Pour des raisons de sécurité les tokens devront être récuperés indépendamment

Le CMS est derrière un oauth2-proxy : sans login GitHub, seules les routes `GET /api/(pages|articles|resources|categories|page-vitrines)` répondent (avec `NEXT_PUBLIC_CMS_TOKEN`), tout autre chemin renvoie la page de login HTML.

## Liens utiles

- [Registre de preuve de covoiturage](https://covoiturage.beta.gouv.fr/)
- [Plan national covoiturage](https://www.ecologie.gouv.fr/covoiturage-en-france-avantages-et-reglementationen-vigueur)
- [Système de Design de l'État (DSFR)](https://www.systeme-de-design.gouv.fr/)
- [beta.gouv.fr](https://beta.gouv.fr/)

## Licence

DINUM / DGITM / ADEME, 2017-2026

Ce projet est développé sous licence [Apache license 2.0](./LICENSE).
