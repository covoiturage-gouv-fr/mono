import os
import re
import sys
from pathlib import Path

from urllib.parse import urlsplit

import dj_database_url
import sites_conformes
from django.core.exceptions import ImproperlyConfigured
from django.utils.csp import CSP
from dotenv import load_dotenv

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent
PACKAGE_DIR = Path(sites_conformes.__file__).resolve().parent


def getenv_bool(key: str, default: bool) -> bool:
    try:
        value = os.environ[key]
    except KeyError:
        return default
    return value.casefold() in ("1", "true")


SECRET_KEY = os.environ["SECRET_KEY"]
DEBUG = getenv_bool("DEBUG", False)
ALLOWED_HOSTS = [h.strip() for h in os.getenv("ALLOWED_HOSTS", "127.0.0.1,.localhost").split(",") if h.strip()]

HOST_PROTO = os.getenv("HOST_PROTO", "https")
HTTPS = HOST_PROTO == "https"

USE_X_FORWARDED_HOST = getenv_bool("USE_X_FORWARDED_HOST", False)
if getenv_bool("USE_X_FORWARDED_PROTO", HTTPS):
    SECURE_PROXY_SSL_HEADER = ("HTTP_X_FORWARDED_PROTO", "https")

HOST_URL = os.getenv("HOST_URL", "localhost")
HOST_PORT = os.getenv("HOST_PORT", "")

# URL de l'API RPC qui reçoit le compteur d'attestations (POST {url}/honor) ; vide = pas de compteur.
ATTESTATION_API_URL = os.getenv("ATTESTATION_API_URL", "")

SF_USE_WHITENOISE = getenv_bool("SF_USE_WHITENOISE", False)
SF_USE_DB_STORAGE = getenv_bool("SF_USE_DB_STORAGE", False)
SF_DISABLE_TUTORIALS = getenv_bool("SF_DISABLE_TUTORIALS", True)
SF_NOINDEX = getenv_bool("SF_NOINDEX", False)
# Aucun accès sortant requis : aucun appel serveur (versions, notifications, tutoriels, oEmbed).
WAGTAIL_ENABLE_WHATS_NEW_BANNER = False
WAGTAILEMBEDS_FINDERS = []
# Réglages lus par le tableau de bord Sites Conformes (valeurs fictives : aucun appel n'est émis).
RELEASES_URL = "https://github.com/numerique-gouv/sites-conformes/releases"
LATEST_RELEASE_URL = ""
ADVERTISE_LATEST_VERSION = False
NOTIFICATIONS_FILE_URL = ""

INSTALLED_APPS = [
    "rpc",
    "wagtail.contrib.forms",
    "wagtail.contrib.redirects",
    "wagtail.contrib.routable_page",
    "wagtail.contrib.settings",
    "wagtail.contrib.typed_table_block",
    "wagtail.api.v2",
    "wagtail.embeds",
    "wagtail.sites",
    "wagtail.users",
    "wagtail.documents",
    "wagtail.images",
    "wagtail.search",
    "wagtail.snippets",
    "wagtail.admin",
    "wagtail",
    "wagtailmarkdown",
    "wagtailmenus",
    "wagtail_honeypot",
    "wagtail_localize",
    "wagtail_localize.locales",
    "wagtail_2fa",
    "django_otp",
    "django_otp.plugins.otp_totp",
    "modelcluster",
    "taggit",
    "rest_framework",
    "widget_tweaks",
    "dsfr",
    "sites_conformes",
    "sites_conformes.customimages",
    "sites_conformes.core",
    "sites_conformes.blog",
    "sites_conformes.events",
    "sites_conformes.forms",
    "sites_conformes.menus",
    "sites_conformes.dashboard",
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.humanize",
    "django.contrib.messages",
    "django.contrib.postgres",
    "django.contrib.sessions",
    "django.contrib.sitemaps",
    "django.contrib.staticfiles",
]

if SF_USE_DB_STORAGE:
    INSTALLED_APPS.append("sites_conformes.db_storage")

if SF_USE_WHITENOISE:
    INSTALLED_APPS.insert(0, "whitenoise.runserver_nostatic")

MIDDLEWARE = [
    "rpc.health.HealthzMiddleware",
    "django.middleware.security.SecurityMiddleware",
    "rpc.headers.PermissionsPolicyMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.middleware.common.CommonMiddleware",
    "django.middleware.csrf.CsrfViewMiddleware",
    "django.middleware.locale.LocaleMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    "sites_conformes.dashboard.middleware.VerifyUserStaticFilesMiddleware",
    "django.contrib.messages.middleware.MessageMiddleware",
    "django.middleware.clickjacking.XFrameOptionsMiddleware",
    "wagtail.contrib.redirects.middleware.RedirectMiddleware",
    "sites_conformes.core.middleware.NoIndexMiddleware",
    "django.middleware.csp.ContentSecurityPolicyMiddleware",
    # Après celui de Django : s'exécute avant lui sur la réponse et choisit la politique de l'admin.
    "rpc.csp.AdminCspMiddleware",
]

if SF_USE_WHITENOISE:
    MIDDLEWARE.insert(2, "whitenoise.middleware.WhiteNoiseMiddleware")

# Admin derrière oauth2-proxy : compte créé depuis l'en-tête X-Forwarded-User (voir rpc/auth.py).
REMOTE_USER_HEADER_AUTH = getenv_bool("REMOTE_USER_HEADER_AUTH", False)
AUTHENTICATION_BACKENDS = ["django.contrib.auth.backends.ModelBackend"]
if REMOTE_USER_HEADER_AUTH:
    # EditorRemoteUserBackend hérite de ModelBackend (permissions) : plus de connexion par mot de passe.
    AUTHENTICATION_BACKENDS = ["rpc.auth.EditorRemoteUserBackend"]
    MIDDLEWARE.insert(
        MIDDLEWARE.index("django.contrib.auth.middleware.AuthenticationMiddleware") + 1,
        "rpc.auth.AdminOnlyRemoteUserMiddleware",
    )
    # Comptes gérés par l'IdP : pas de mot de passe local à changer.
    WAGTAIL_PASSWORD_MANAGEMENT_ENABLED = False
    WAGTAILUSERS_PASSWORD_ENABLED = False
# Aucun serveur de mail configuré.
WAGTAIL_PASSWORD_RESET_ENABLED = False

ROOT_URLCONF = "config.urls"
WSGI_APPLICATION = "config.wsgi.application"

TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        # rpc/overrides en premier : remplace des gabarits amont qui contiennent du JS en ligne (CSP).
        "DIRS": [BASE_DIR / "rpc" / "overrides", PACKAGE_DIR / "templates"],
        "APP_DIRS": True,
        "OPTIONS": {
            "context_processors": [
                "django.template.context_processors.debug",
                "django.template.context_processors.request",
                "django.contrib.auth.context_processors.auth",
                "django.contrib.messages.context_processors.messages",
                "wagtail.contrib.settings.context_processors.settings",
                "wagtailmenus.context_processors.wagtailmenus",
                "sites_conformes.core.context_processors.skiplinks",
                "sites_conformes.core.context_processors.iframe",
            ],
        },
    },
]

DATABASES = {
    "default": dj_database_url.parse(
        os.environ["DATABASE_URL"],
        conn_max_age=600,
        conn_health_checks=True,
        ssl_require=getenv_bool("DATABASE_SSL_REQUIRE", not DEBUG),
    )
}

LANGUAGE_CODE = "fr"
TIME_ZONE = "Europe/Paris"
USE_I18N = True
USE_TZ = True
WAGTAIL_I18N_ENABLED = True
WAGTAIL_CONTENT_LANGUAGES = LANGUAGES = [("fr", "Français")]
LOCALE_PATHS = [PACKAGE_DIR / "locale"]

STORAGES = {
    "default": {"BACKEND": "django.core.files.storage.FileSystemStorage"},
    "staticfiles": {"BACKEND": "django.contrib.staticfiles.storage.StaticFilesStorage"},
}
if SF_USE_WHITENOISE:
    STORAGES["staticfiles"] = {"BACKEND": "whitenoise.storage.CompressedManifestStaticFilesStorage"}
if SF_USE_DB_STORAGE:
    STORAGES["default"] = {"BACKEND": "sites_conformes.db_storage.storage.DatabaseStorage"}

STATIC_URL = "static/"
STATIC_ROOT = BASE_DIR / "staticfiles"
STATICFILES_DIRS = (PACKAGE_DIR / "static",)
MEDIA_URL = "medias/"
MEDIA_ROOT = BASE_DIR / "medias"

# Médias sur S3 : mêmes variables que l'image amont de Sites Conformes.
if os.getenv("S3_HOST"):
    s3_protocol = os.getenv("S3_PROTOCOL", "https")
    if s3_protocol not in ("http", "https") or (s3_protocol == "http" and not DEBUG):
        raise ImproperlyConfigured("S3_PROTOCOL doit valoir « https » (« http » n'est admis qu'en DEBUG).")
    for s3_name, s3_pattern in (
        ("S3_HOST", r"[A-Za-z0-9.-]+(:\d+)?"),
        ("S3_BUCKET_NAME", r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"),
    ):
        if not re.fullmatch(s3_pattern, os.environ[s3_name]):
            raise ImproperlyConfigured(f"{s3_name} invalide : valeur non conforme au format attendu.")
    s3_endpoint = f"{s3_protocol}://{os.environ['S3_HOST']}"
    s3_addressing_style = os.getenv("S3_ADDRESSING_STYLE", "virtual")
    if s3_addressing_style not in ("path", "virtual"):
        raise ImproperlyConfigured("S3_ADDRESSING_STYLE doit valoir « path » ou « virtual ».")
    STORAGES["default"] = {
        "BACKEND": "storages.backends.s3.S3Storage",
        "OPTIONS": {
            "bucket_name": os.environ["S3_BUCKET_NAME"],
            "access_key": os.environ["S3_KEY_ID"],
            "secret_key": os.environ["S3_KEY_SECRET"],
            "endpoint_url": s3_endpoint,
            "addressing_style": s3_addressing_style,
            "region_name": os.getenv("S3_BUCKET_REGION", "fr"),
            "file_overwrite": False,
            "location": os.getenv("S3_LOCATION", ""),
        },
    }
    MEDIA_URL = f"{s3_endpoint}/"
    if s3_addressing_style == "virtual":
        MEDIA_URL = f"{s3_protocol}://{os.environ['S3_BUCKET_NAME']}.{os.environ['S3_HOST']}/"
# Pods éphémères : sans S3 ni stockage en base, les médias téléversés seraient perdus (collectstatic du build : sans objet).
elif not (DEBUG or SF_USE_DB_STORAGE or "collectstatic" in sys.argv):
    raise ImproperlyConfigured("Aucun stockage des médias : définir S3_HOST ou SF_USE_DB_STORAGE=true.")

# Téléversements : documents limités à quelques formats et 10 Mo ; le SVG reste exclu des images.
WAGTAILDOCS_EXTENSIONS = ["pdf", "docx", "odt", "xlsx", "ods", "pptx", "odp", "csv", "txt"]
WAGTAILDOCS_MAX_UPLOAD_SIZE = 10 * 1024 * 1024
WAGTAILIMAGES_MAX_IMAGE_PIXELS = 40_000_000
DATA_UPLOAD_MAX_MEMORY_SIZE = 10 * 1024 * 1024

DEFAULT_AUTO_FIELD = "django.db.models.AutoField"
DATA_UPLOAD_MAX_NUMBER_FIELDS = 10000

WAGTAIL_SITE_NAME = os.getenv("SITE_NAME", "RPC")
WAGTAILADMIN_PATH = os.getenv("WAGTAILADMIN_PATH", "cms-admin/")
WAGTAILADMIN_BASE_URL = f"{HOST_PROTO}://{HOST_URL}" + (f":{HOST_PORT}" if HOST_PORT else "")
WAGTAILIMAGES_IMAGE_MODEL = "sites_conformes_customimages.CustomImage"
WAGTAIL_ENABLE_UPDATE_CHECK = False
WAGTAIL_GRAVATAR_PROVIDER_URL = None
WAGTAIL_PASSWORD_REQUIRED_TEMPLATE = "sites_conformes_core/password_required.html"  # nosec B105
WAGTAILMENUS_FLAT_MENUS_EDITABLE_IN_WAGTAILADMIN = False
WAGTAILMENUS_MAIN_MENUS_EDITABLE_IN_WAGTAILADMIN = False
HONEYPOT_ENABLED_DEFAULT = True
WAGTAIL_2FA_REQUIRED = getenv_bool("WAGTAIL_2FA_REQUIRED", not (REMOTE_USER_HEADER_AUTH or DEBUG))

LOGIN_URL = f"/{WAGTAILADMIN_PATH}login/"
LOGOUT_URL = f"/{WAGTAILADMIN_PATH}logout/"
WAGTAIL_FRONTEND_LOGIN_URL = LOGIN_URL

CSRF_FAILURE_VIEW = "sites_conformes.core.views.csrf_failure"
CSRF_TRUSTED_ORIGINS = [o for o in os.getenv("CSRF_TRUSTED_ORIGINS", "").replace(" ", "").split(",") if o]

DSFR_USE_INTEGRITY_CHECKSUMS = getenv_bool("DSFR_USE_INTEGRITY_CHECKSUMS", False)
SECURE_REFERRER_POLICY = "strict-origin-when-cross-origin"
# L'aperçu de page de Wagtail repasse lui-même à SAMEORIGIN sur ses vues.
X_FRAME_OPTIONS = "DENY"

AUTH_PASSWORD_VALIDATORS = [
    {"NAME": "django.contrib.auth.password_validation.UserAttributeSimilarityValidator"},
    {"NAME": "django.contrib.auth.password_validation.MinimumLengthValidator", "OPTIONS": {"min_length": 15}},
    {"NAME": "django.contrib.auth.password_validation.CommonPasswordValidator"},
    {"NAME": "django.contrib.auth.password_validation.NumericPasswordValidator"},
]

# Cookies « secure » dès que le site est servi en https (le développement local reste en http).
SECURE_COOKIES = getenv_bool("SECURE_COOKIES", HTTPS)
SESSION_COOKIE_SECURE = SECURE_COOKIES
CSRF_COOKIE_SECURE = SECURE_COOKIES
SESSION_COOKIE_AGE = 12 * 3600

SECURE_HSTS_SECONDS = int(os.getenv("SECURE_HSTS_SECONDS", "31536000" if HTTPS else "0"))
SECURE_HSTS_INCLUDE_SUBDOMAINS = SECURE_HSTS_SECONDS > 0
SECURE_SSL_REDIRECT = getenv_bool("SECURE_SSL_REDIRECT", HTTPS)
# Pas de preload : décision de déploiement, pas du projet.
SILENCED_SYSTEM_CHECKS = ["security.W021"]

# Les 500 sont tracées sur stderr même avec DEBUG désactivé.
LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "handlers": {"console": {"class": "logging.StreamHandler"}},
    "root": {"handlers": ["console"], "level": os.getenv("LOG_LEVEL", "INFO")},
}

# Types de pages de Sites Conformes retirés de la création (cf. rpc/apps.py) ; vider pour les réactiver.
RPC_DISABLED_PAGE_TYPES = [
    "sites_conformes_core.ContentPage",
    "sites_conformes_core.CatalogIndexPage",
    "sites_conformes_blog.BlogIndexPage",
    "sites_conformes_blog.BlogEntryPage",
    "sites_conformes_events.EventsIndexPage",
    "sites_conformes_events.EventEntryPage",
    "sites_conformes_forms.FormPage",
]

# CSP : appliquée par défaut hors DEBUG (CSP_ENFORCE=false pour observer seulement) ; violations journalisées via /csp-report.
_api_origin = "{0.scheme}://{0.netloc}".format(urlsplit(ATTESTATION_API_URL)) if ATTESTATION_API_URL else None
_media_origin = [MEDIA_URL.rstrip("/")] if MEDIA_URL.startswith("http") else []
CSP_PUBLIC = {
    "default-src": [CSP.NONE],
    "script-src": [CSP.SELF],
    "style-src": [CSP.SELF],
    "style-src-attr": [CSP.UNSAFE_INLINE],
    "img-src": [CSP.SELF, "data:", *_media_origin],
    "font-src": [CSP.SELF],
    "connect-src": [CSP.SELF, "https://api-adresse.data.gouv.fr", *([_api_origin] if _api_origin else [])],
    "manifest-src": [CSP.SELF],
    "frame-src": [CSP.NONE],
    "frame-ancestors": [CSP.NONE],
    "base-uri": [CSP.SELF],
    "form-action": [CSP.SELF],
    "object-src": [CSP.NONE],
    "report-uri": ["/csp-report"],
}
# L'admin Wagtail a besoin de scripts et styles en ligne : politique plus large, sous le chemin de l'admin.
CSP_ADMIN = {
    "default-src": [CSP.SELF],
    "script-src": [CSP.SELF, CSP.UNSAFE_INLINE],
    "style-src": [CSP.SELF, CSP.UNSAFE_INLINE],
    "img-src": [CSP.SELF, "data:", "blob:", *_media_origin],
    "font-src": [CSP.SELF, "data:"],
    "connect-src": [CSP.SELF],
    "frame-src": [CSP.SELF],
    "frame-ancestors": [CSP.SELF],
    "base-uri": [CSP.SELF],
    "form-action": [CSP.SELF],
    "object-src": [CSP.NONE],
    "report-uri": ["/csp-report"],
}
CSP_ENFORCE = getenv_bool("CSP_ENFORCE", not DEBUG)
if CSP_ENFORCE:
    SECURE_CSP = CSP_PUBLIC
else:
    SECURE_CSP_REPORT_ONLY = CSP_PUBLIC
