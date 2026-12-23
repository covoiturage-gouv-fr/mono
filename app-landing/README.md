# app-landing

Preuve d'approche : un site éditorial [Sites Conformes](https://github.com/numerique-gouv/sites-conformes) (Django + Wagtail, paquet PyPI `sites-conformes==4.4.0`) enrichi d'un bloc propre au RPC, le formulaire d'attestation sur l'honneur de covoiturage. Le PDF est généré dans le navigateur : le nom et l'adresse ne sont jamais envoyés au serveur.

## Lancer

Prérequis : `uv`, `just`, Docker (PostgreSQL jetable), Node (tests JS).

```sh
cp .env.example .env
just install
just db        # PostgreSQL sur 127.0.0.1:54329
just migrate
uv run python manage.py create_demo_attestation_page
uv run python manage.py createsuperuser
just dev       # http://localhost:8000/attestation/ (FAQ), /attestation/secteur-prive/ et /attestation/secteur-public/ ; admin : /cms-admin/
```

La commande est idempotente : elle crée l'arborescence `/attestation/` (FAQ) > `secteur-prive`, `secteur-public`, et migre l'ancien état (formulaires sur `/attestation/` et `/attestation-public/`, déplacée avec redirection). Une page `/attestation/` déjà éditée sans formulaire n'est pas modifiée.

Si un shell définit `PYTHONPATH` (Nix), préfixer les commandes par `env -u PYTHONPATH`.

Variables : voir `.env.example` et la table du déploiement ci-dessous.

## Tester

`just test` lance les tests Django (PostgreSQL requis) puis `node --test` sur le JS (validation, adresses BAN, compteur). Arrêt de la base : `docker stop landing-pg-test`.

## Ajouter un bloc

1. Créer le bloc dans `rpc/blocks.py` et son gabarit dans `rpc/templates/rpc/blocks/`.
2. L'ajouter à la liste `body` de `RpcPage` dans `rpc/models.py`, puis `manage.py makemigrations rpc`.

`RpcPage.body` = `STREAMFIELD_COMMON_BLOCKS` (privé des iframes, voir « Sécurité ») + blocs RPC : les éditeurs mélangent blocs DSFR standards (accordéons, alertes...) et blocs RPC.

## Ajouter un type d'attestation

1. Une entrée dans `FORM_TYPES` (`rpc/blocks.py`) : libellé et modèle PDF (dans `rpc/static/rpc/pdf/`).
2. Un gabarit `attestation_form_<type>.html` (champs via `_field.html`, `_radio.html`, `_checkbox.html` ; `address=True` active l'autocomplétion BAN).
3. Côté JS : règles dans `validation-<type>.js` (via `createSchema` de `rules.js`), dessin du PDF dans `pdf-<type>.js`, puis une entrée dans `form-types.js` (clé du brouillon `localStorage`, type du compteur, mise à jour de l'affichage).
4. Tests : `tests/validation-<type>.test.js` et un cas dans `rpc/tests/test_rpc_page.py`.

Les `id` HTML sont préfixés par le type (`public-name`) : deux formulaires de types différents peuvent cohabiter sur une page.

## Autocomplétion d'adresse

Les champs adresse (domicile, lieu de travail) proposent des suggestions de la Base Adresse Nationale. L'adresse saisie est envoyée à `api-adresse.data.gouv.fr` depuis le navigateur, comme dans l'application actuelle ; rien n'est envoyé à notre serveur. La saisie libre reste possible. Le brouillon du formulaire (`localStorage`) est effacé après le téléchargement du PDF.

## pdf-lib embarqué

`rpc/static/rpc/js/pdf-lib.esm.min.js` : pdf-lib 1.17.1 (version de l'ancienne application `app-attestation-forms`, supprimée), fichier `dist/pdf-lib.esm.min.js` du paquet npm. Seule modification : la ligne `//# sourceMappingURL` est retirée (le `.map` n'est pas embarqué et `collectstatic` échouait avec le manifeste).

- Source : <https://registry.npmjs.org/pdf-lib/-/pdf-lib-1.17.1.tgz> (intégrité du tarball identique à celle du lockfile)
- sha256 du fichier modifié : `e58dd9b7973ff56484b2b0d1aea44eada7e213ac524036302e4a8f2fb7260c70`

Les modèles `rpc/static/rpc/pdf/certificate_ltd.pdf` et `certificate_public.pdf` proviennent de l'ancienne application `app-attestation-forms` (supprimée) ; ils sont désormais maintenus ici.

## Déploiement

Image `ghcr.io/covoiturage-gouv-fr/landing`, construite depuis `docker/landing/Dockerfile` (contexte `./app-landing`), publiée à chaque push sur `next` ou `main` qui touche `app-landing/` ou `docker/landing/`.

La numérotation est propre au site, indépendante des releases de l'API : la version est celle de `app-landing/pyproject.toml`. Depuis `next`, l'image est taguée `vX.Y.Z-rc.N` (N = numéro d'exécution du workflow, croissant) ; depuis `main`, `vX.Y.Z`, publiée une seule fois (le workflow échoue si le tag existe déjà). Après une version stable, incrémenter la version (`pyproject.toml`, puis `uv lock`) pour que les préversions suivantes lui soient supérieures.

Sonde : `GET /healthz` (sans base de données, répond quel que soit le `Host` : IP du pod, sans redirection https). Avant chaque déploiement : `python manage.py migrate`. Hors `DEBUG`, le démarrage échoue sans stockage des médias (`S3_HOST` ou `SF_USE_DB_STORAGE=true`) : ces variables sont donc aussi requises pour `migrate`.

Médias S3 : en déploiement, la politique réseau n'autorise que l'hôte du bucket en virtual-host. Passer en `path` demande d'abord d'ouvrir le nom générique côté infra ; retour arrière = revenir à l'image précédente.

Le serveur n'a besoin d'aucun accès sortant vers Internet : les appels serveur de Wagtail et de Sites Conformes (versions, notifications, tutoriels, oEmbed, Gravatar) sont désactivés dans `config/settings.py`. Reste hors réglage : l'import de pages depuis un autre site Sites Conformes (action explicite d'un éditeur) et les traducteurs automatiques de `wagtail_localize` s'ils sont configurés.

| Variable | Rôle | Défaut |
| --- | --- | --- |
| `SECRET_KEY` | clé secrète Django (obligatoire) | |
| `DATABASE_URL` | PostgreSQL (obligatoire) | |
| `ALLOWED_HOSTS` | hôtes autorisés, séparés par des virgules | `127.0.0.1,.localhost` |
| `HOST_URL`, `HOST_PROTO`, `HOST_PORT` | URL publique (liens absolus de l'admin) ; `HOST_PROTO=https` active les cookies `secure`, HSTS, la redirection https et `X-Forwarded-Proto` | `localhost`, `https`, vide |
| `CSRF_TRUSTED_ORIGINS` | origines https autorisées pour les formulaires | vide |
| `USE_X_FORWARDED_PROTO` | croire `X-Forwarded-Proto` (la passerelle doit l'écraser et le pod ne doit être joignable que par elle) | `true` si `HOST_PROTO=https` |
| `SECURE_HSTS_SECONDS` | durée HSTS (sous-domaines inclus si > 0) | `31536000` si `HOST_PROTO=https`, sinon `0` |
| `SECURE_SSL_REDIRECT` | redirection http vers https (`/healthz` exemptée) | `true` si `HOST_PROTO=https` |
| `SECURE_COOKIES` | cookies de session et CSRF `secure` | `true` si `HOST_PROTO=https` |
| `DEBUG` | mode développement (`true`) : CSP en observation, pas de TLS PostgreSQL, pas de 2FA, médias sur disque | `false` |
| `DATABASE_SSL_REQUIRE` | connexion PostgreSQL en TLS (`sslmode=require`) | `true` hors `DEBUG` |
| `WAGTAIL_2FA_REQUIRED` | 2FA obligatoire pour les éditeurs | `true` hors `DEBUG` et hors `REMOTE_USER_HEADER_AUTH` |
| `CSP_ENFORCE` | `true` : la CSP est appliquée ; `false` : en observation seule | `true` hors `DEBUG` |
| `SF_NOINDEX` | `true` : `X-Robots-Tag: noindex, nofollow` sur toutes les réponses | `false` |
| `LOG_LEVEL` | niveau de journalisation (stderr) | `INFO` |
| `S3_HOST`, `S3_BUCKET_NAME`, `S3_KEY_ID`, `S3_KEY_SECRET`, `S3_PROTOCOL`, `S3_BUCKET_REGION`, `S3_LOCATION`, `S3_ADDRESSING_STYLE` | médias sur S3 (sinon système de fichiers) ; `S3_ADDRESSING_STYLE` : `virtual` (défaut, URL `https://<bucket>.<S3_HOST>/`, origine reprise dans la CSP) ou `path` ; `S3_PROTOCOL` : `https` (`http` en `DEBUG` seulement), `S3_HOST` : nom d'hôte avec port facultatif, `S3_BUCKET_NAME` : nom de bucket S3 valide | |
| `ATTESTATION_API_URL` | origine de l'API qui reçoit le compteur (`POST {url}/honor`, `{type, employer}`, échec ignoré) ; vide : aucun compteur, aucune requête | vide |
| `REMOTE_USER_HEADER_AUTH` | authentification de l'admin par en-tête oauth2-proxy (voir « Sécurité ») | `false` |
| `SF_USE_WHITENOISE`, `SF_USE_DB_STORAGE` | statiques via WhiteNoise, stockage en base | `false` |

## Sécurité

### Authentification par en-tête (`REMOTE_USER_HEADER_AUTH=true`)

`rpc/auth.py` fait confiance à `X-Forwarded-User` (login GitHub) et `X-Forwarded-Email` posés par oauth2-proxy. Le compte est créé à la première visite, l'e-mail est recopié à chaque connexion, et un compte nouvellement créé rejoint le groupe Wagtail « Editors » (ou « Éditeurs »). Il n'y a plus de connexion par mot de passe (le backend d'en-tête hérite de `ModelBackend`, les permissions fonctionnent) ; la déconnexion de l'admin passe par `/oauth2/sign_out?rd=/`.

- L'en-tête n'est pris en compte que si le chemin décodé **et** la cible brute (`RAW_URI`, fournie par gunicorn) sont sous `/cms-admin/` : pas de `%`, `//`, `..` ni `\` dans la cible brute, et sans `RAW_URI` la requête n'est pas de confiance (`/%63ms-admin/` ne passe pas). Partout ailleurs l'en-tête est ignoré : ni authentification, ni création de compte, ni fermeture de session.
- Sur l'admin, une requête sans en-tête met fin à la session.
- L'en-tête ouvre la session du compte de même nom, superutilisateur compris : le proxy doit restreindre l'accès à un groupe fermé de personnes, et tout compte qu'il laisse passer devient éditeur.
- **Ce n'est qu'une défense en profondeur.** Le déploiement DOIT supprimer des requêtes clientes `X-Forwarded-User`, `X-Forwarded-Email`, `X-Forwarded-Groups`, `X-Forwarded-Preferred-Username` et `X-Forwarded-Access-Token` à la passerelle, et restreindre l'entrée du pod à la passerelle / oauth2-proxy (NetworkPolicy). Sans cela l'en-tête est falsifiable.
- Ce mécanisme et une surcharge `DJANGO_SETTINGS_MODULE` qui ajoute son propre `RemoteUserMiddleware` / `RemoteUserBackend` ne doivent **pas** être activés ensemble. `MIDDLEWARE` (liste, avec `AuthenticationMiddleware` sous son nom complet) et `AUTHENTICATION_BACKENDS` (liste) restent extensibles par une telle surcharge.
- Éditeurs avec 2FA obligatoire (`WAGTAIL_2FA_REQUIRED`) : non prévu avec ce mode.

### CSP

Politique publique stricte (`default-src 'none'`, scripts et styles `'self'`, `connect-src` limité à la BAN et à l'origine de `ATTESTATION_API_URL`, médias S3 pour les images). Elle est appliquée (`Content-Security-Policy`) hors `DEBUG` ; `CSP_ENFORCE=false` la repasse en `Content-Security-Policy-Report-Only`. L'admin Wagtail a besoin de scripts et styles en ligne : politique plus large (`CSP_ADMIN`, appliquée par `rpc/csp.py`), enforcée ou en observation comme la politique publique. Les violations sont envoyées à `POST /csp-report` (`report-uri`) et journalisées en `WARNING` (logger `rpc.csp_report`) : types de contenu `application/csp-report`, `application/reports+json` et `application/json` seulement (415 sinon), 2 Ko lus au maximum, champs retenus limités à `document-uri`, `blocked-uri` et la directive, sans paramètres d'URL. Le débit est à limiter à la passerelle. Les gabarits amont à JS en ligne (`notice`, `share`, `cookie_banner`) sont remplacés dans `rpc/overrides/` (JS dans `rpc/static/rpc/js/`) ; à revoir à chaque montée de `sites-conformes`. Conséquence connue : les scripts personnalisés, onclick et iframes saisis par les éditeurs sont bloqués. Les scripts saisis dans les réglages « scripts personnalisés » de l'admin sont bloqués par la CSP appliquée.

### Contenu éditorial retiré

- `RpcPage.body` n'offre plus le bloc « Iframe », y compris dans les blocs conteneurs (colonnes, onglets, fond pleine largeur, menu latéral) : `rpc/sanitize.py` en produit des copies filtrées, sans toucher aux blocs amont. Un test parcourt l'arbre des blocs et échoue si une future version amont ajoute un conteneur qui en contient. Le bloc « HTML » est conservé : un éditeur peut donc publier du HTML arbitraire, scripts compris si la CSP est en observation (appliquée, elle bloque les scripts en ligne).
- Les types de pages amont ne sont plus créables (liste `RPC_DISABLED_PAGE_TYPES` dans `config/settings.py`, appliquée par `rpc/apps.py`) : contenu, catalogue, blog (index, article), événements (index, article) et formulaires (`FormPage` conserve des réponses = données personnelles). Il ne reste que `RpcPage`. Les pages existantes restent servies. Pour réactiver un type : le retirer de la liste.
- Documents : formats `pdf, docx, odt, xlsx, ods, pptx, odp, csv, txt`, 10 Mo ; images sans SVG, 40 millions de pixels au plus.
- En-tête `Permissions-Policy` : caméra, micro, géolocalisation, paiement et USB désactivés (`rpc/headers.py`).

## Hors périmètre

- Production : ProConnect, Sentry.
