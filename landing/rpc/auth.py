from django.conf import settings
from django.contrib.auth.backends import RemoteUserBackend
from django.contrib.auth.middleware import RemoteUserMiddleware
from django.contrib.auth.models import Group
from wagtail.admin.views.account import LogoutView

EDITOR_GROUP_NAMES = ("Editors", "Éditeurs")


def is_trusted_admin_request(request):
    """Vrai si la cible brute de la requête, et pas seulement le chemin décodé, est sous l'admin.

    Le serveur décode le chemin avant Django (`/%63ms-admin/` devient `/cms-admin/`) alors que la
    passerelle peut router sur la cible brute : sans RAW_URI ou avec `%`, `//`, `..` ou `\\`, on refuse.
    """
    raw = request.META.get("RAW_URI", "")
    raw_path = raw.split("?", 1)[0]
    prefix = f"/{settings.WAGTAILADMIN_PATH}"
    if not raw_path.startswith(prefix) or request.path_info != raw_path:
        return False
    return not any(bad in raw_path for bad in ("%", "//", "..", "\\"))


class AdminOnlyRemoteUserMiddleware(RemoteUserMiddleware):
    """Authentifie via l'en-tête d'oauth2-proxy, uniquement sur l'admin (derrière le proxy).

    Les pages publiques sont servies sans proxy : l'en-tête y est falsifiable, donc ignoré, et une
    requête publique sans en-tête ne ferme pas la session. Sur l'admin, sans en-tête la session s'arrête.
    """

    header = "HTTP_X_FORWARDED_USER"
    # Seul process_request porte la garde de chemin : pas de variante asynchrone.
    async_capable = False

    def process_request(self, request):
        if not is_trusted_admin_request(request):
            return None
        return super().process_request(request)


class EditorRemoteUserBackend(RemoteUserBackend):
    """Crée le compte à la première visite ; un compte créé rejoint le groupe des éditeurs."""

    def configure_user(self, request, user, created=True):
        email = request.META.get("HTTP_X_FORWARDED_EMAIL", "")
        if email and user.email != email:
            user.email = email
            user.save(update_fields=["email"])
        if created:
            group = Group.objects.filter(name__in=EDITOR_GROUP_NAMES).first()
            if group:
                user.groups.add(group)
        return user


class ProxyLogoutView(LogoutView):
    """Avec l'authentification par en-tête, la déconnexion passe par oauth2-proxy sinon la requête suivante reconnecte."""

    @property
    def next_page(self):
        if settings.REMOTE_USER_HEADER_AUTH:
            return "/oauth2/sign_out?rd=/"
        return super().next_page
