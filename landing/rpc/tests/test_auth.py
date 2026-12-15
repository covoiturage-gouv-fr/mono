from django.contrib.auth import get_user_model
from django.contrib.auth.middleware import PersistentRemoteUserMiddleware
from django.contrib.auth.models import Group
from django.test import TestCase, override_settings
from wagtail.models import Site

from rpc.models import RpcPage

User = get_user_model()

ADMIN = "/cms-admin/"
HEADERS = {"HTTP_X_FORWARDED_USER": "octocat", "HTTP_X_FORWARDED_EMAIL": "octo@example.test"}


def enabled_settings():
    from django.conf import settings

    middleware = list(settings.MIDDLEWARE)
    after = middleware.index("django.contrib.auth.middleware.AuthenticationMiddleware") + 1
    middleware.insert(after, "rpc.auth.AdminOnlyRemoteUserMiddleware")
    backends = ["rpc.auth.EditorRemoteUserBackend"]
    return override_settings(MIDDLEWARE=middleware, AUTHENTICATION_BACKENDS=backends, REMOTE_USER_HEADER_AUTH=True)


def get(client, path, headers=True, raw=None, **extra):
    """Requête vue du serveur WSGI : RAW_URI est la cible brute (gunicorn la fournit, pas le client de test)."""
    extra["RAW_URI"] = path if raw is None else raw
    if headers:
        extra = {**HEADERS, **extra}
    return client.get(path, **extra)


def public_url():
    root = Site.objects.get(is_default_site=True).root_page
    page = RpcPage(title="Page", slug="page", body="[]")
    root.add_child(instance=page)
    page.save_revision().publish()
    return page.url


def is_logged_in(response):
    return response.wsgi_request.user.is_authenticated


class DefaultSettingsTest(TestCase):
    def test_feature_is_disabled_by_default(self):
        from django.conf import settings

        self.assertFalse(settings.REMOTE_USER_HEADER_AUTH)
        self.assertNotIn("rpc.auth.AdminOnlyRemoteUserMiddleware", settings.MIDDLEWARE)

    def test_header_is_ignored_everywhere_when_disabled(self):
        for path in (ADMIN, public_url()):
            response = get(self.client, path)
            self.assertFalse(is_logged_in(response), path)
        self.assertFalse(User.objects.filter(username="octocat").exists())


class PasswordSettingsTest(TestCase):
    def test_password_reset_is_always_off(self):
        from django.conf import settings

        self.assertFalse(settings.WAGTAIL_PASSWORD_RESET_ENABLED)
        self.assertTrue(getattr(settings, "WAGTAIL_PASSWORD_MANAGEMENT_ENABLED", True))  # connexion locale conservée


class EnabledSettingsTest(TestCase):
    def setUp(self):
        context = enabled_settings()
        context.enable()
        self.addCleanup(context.disable)

    def test_header_on_admin_path_creates_and_authenticates_an_editor(self):
        response = get(self.client, f"{ADMIN}login/")

        user = User.objects.get(username="octocat")
        self.assertTrue(is_logged_in(response))
        self.assertEqual(response.wsgi_request.user, user)
        self.assertEqual(user.email, "octo@example.test")
        self.assertEqual(list(user.groups.values_list("name", flat=True)), ["Editors"])

    def test_authenticated_editor_reaches_the_admin(self):
        response = get(self.client, ADMIN, follow=True)

        self.assertEqual(response.status_code, 200)
        self.assertTrue(is_logged_in(response))

    def test_second_visit_does_not_duplicate_or_readd_the_group(self):
        get(self.client, f"{ADMIN}login/")
        User.objects.get(username="octocat").groups.clear()

        get(self.client, f"{ADMIN}login/")

        self.assertEqual(User.objects.filter(username="octocat").count(), 1)
        self.assertEqual(User.objects.get(username="octocat").groups.count(), 0)

    def test_email_follows_the_header(self):
        get(self.client, f"{ADMIN}login/")
        self.client.logout()

        get(self.client, f"{ADMIN}login/", HTTP_X_FORWARDED_EMAIL="new@example.test")

        self.assertEqual(User.objects.get(username="octocat").email, "new@example.test")

    def test_missing_group_does_not_crash(self):
        Group.objects.filter(name__in=["Editors", "Éditeurs"]).delete()

        response = get(self.client, f"{ADMIN}login/")

        self.assertTrue(is_logged_in(response))
        self.assertEqual(User.objects.get(username="octocat").groups.count(), 0)

    def test_french_group_name_is_used_when_it_exists(self):
        Group.objects.filter(name="Editors").delete()
        group = Group.objects.create(name="Éditeurs")

        get(self.client, f"{ADMIN}login/")

        self.assertEqual(list(User.objects.get(username="octocat").groups.all()), [group])

    def test_spoofed_header_on_public_path_is_ignored(self):
        response = get(self.client, public_url())

        self.assertEqual(response.status_code, 200)
        self.assertFalse(is_logged_in(response))
        self.assertFalse(User.objects.filter(username="octocat").exists())

    def test_spoofed_header_on_other_public_routes_is_ignored(self):
        for path in ("/sitemap.xml", "/documents/1/file.pdf", "/cms-admin-not/", "/"):
            response = get(self.client, path)
            self.assertFalse(is_logged_in(response), path)
        self.assertFalse(User.objects.filter(username="octocat").exists())

    def test_header_for_another_user_does_not_replace_the_session_on_public_path(self):
        User.objects.create_user("alice", password="x")
        self.client.force_login(User.objects.get(username="alice"), backend="rpc.auth.EditorRemoteUserBackend")

        response = get(self.client, public_url())

        self.assertEqual(response.wsgi_request.user.username, "alice")
        self.assertFalse(User.objects.filter(username="octocat").exists())

    def test_existing_session_stays_valid_on_public_pages_without_header(self):
        get(self.client, f"{ADMIN}login/")

        response = get(self.client, public_url(), headers=False)

        self.assertEqual(response.wsgi_request.user.username, "octocat")

    def test_session_ends_when_the_header_disappears_on_the_admin(self):
        get(self.client, f"{ADMIN}login/")

        response = get(self.client, f"{ADMIN}login/", headers=False)

        self.assertFalse(is_logged_in(response))

    def test_headerless_public_request_does_not_log_out(self):
        get(self.client, f"{ADMIN}login/")
        get(self.client, public_url(), headers=False)

        response = get(self.client, f"{ADMIN}login/", headers=False, raw="/not-trusted")

        self.assertEqual(response.wsgi_request.user.username, "octocat")

    def test_untrusted_raw_targets_are_ignored(self):
        for raw in (
            None,  # pas de RAW_URI : serveur inconnu
            "/%63ms-admin/login/",
            "/cms-admin/../cms-admin/login/",
            "/cms-admin/%2e%2e/",
            "//cms-admin/login/",
            "/cms-admin//login/",
            "/cms-admin/login/%2f",
            "/cms-admin%2flogin/",
            "/public/../cms-admin/login/",
            "/",
        ):
            kwargs = {"RAW_URI": raw} if raw else {}
            response = self.client.get(f"{ADMIN}login/", **kwargs, **HEADERS)
            self.assertFalse(is_logged_in(response), raw)
        self.assertFalse(User.objects.filter(username="octocat").exists())

    def test_raw_target_with_query_string_is_trusted(self):
        response = get(self.client, f"{ADMIN}login/", raw=f"{ADMIN}login/?next=%2Fcms-admin%2F")

        self.assertTrue(is_logged_in(response))


class LogoutTest(TestCase):
    def setUp(self):
        self.user = User.objects.create_superuser("root", "r@example.test", "x")
        self.client.force_login(self.user)

    def test_logout_returns_to_the_wagtail_login_by_default(self):
        response = self.client.post(f"{ADMIN}logout/")

        self.assertRedirects(response, f"{ADMIN}login/", fetch_redirect_response=False)

    @override_settings(REMOTE_USER_HEADER_AUTH=True)
    def test_logout_goes_through_the_proxy_sign_out_with_header_auth(self):
        response = self.client.post(f"{ADMIN}logout/")

        self.assertRedirects(response, "/oauth2/sign_out?rd=/", fetch_redirect_response=False)
        self.assertNotIn("_auth_user_id", self.client.session)


class HeaderBackendTest(TestCase):
    def test_header_backend_is_the_only_backend_and_keeps_permissions(self):
        from django.contrib.auth.backends import ModelBackend

        from rpc.auth import EditorRemoteUserBackend

        self.assertTrue(issubclass(EditorRemoteUserBackend, ModelBackend))
        with enabled_settings():
            from django.conf import settings

            self.assertEqual(settings.AUTHENTICATION_BACKENDS[0], "rpc.auth.EditorRemoteUserBackend")
            get(self.client, f"{ADMIN}login/")
            user = User.objects.get(username="octocat")
            self.assertTrue(user.has_perm("wagtailadmin.access_admin"))


class OverrideMiddleware(PersistentRemoteUserMiddleware):
    header = "HTTP_X_FORWARDED_USER"


class SettingsOverrideTest(TestCase):
    """Une surcharge des réglages (`from config.settings import *`) qui ajoute son middleware et son backend d'en-tête."""

    def setUp(self):
        from django.conf import settings

        self.assertIsInstance(settings.MIDDLEWARE, list)
        self.assertIsInstance(settings.AUTHENTICATION_BACKENDS, list)
        middleware = list(settings.MIDDLEWARE)
        middleware.insert(
            middleware.index("django.contrib.auth.middleware.AuthenticationMiddleware") + 1,
            "rpc.tests.test_auth.OverrideMiddleware",
        )
        backends = ["django.contrib.auth.backends.RemoteUserBackend", *settings.AUTHENTICATION_BACKENDS]
        context = override_settings(MIDDLEWARE=middleware, AUTHENTICATION_BACKENDS=backends)
        context.enable()
        self.addCleanup(context.disable)

    def test_admin_request_with_the_header_authenticates(self):
        response = self.client.get(f"{ADMIN}login/", HTTP_X_FORWARDED_USER="octocat")

        self.assertTrue(is_logged_in(response))
        self.assertTrue(User.objects.filter(username="octocat").exists())

    def test_our_middleware_still_behaves(self):
        with self.settings(SF_NOINDEX=True):
            admin = self.client.get(f"{ADMIN}login/", HTTP_X_FORWARDED_USER="octocat")
            public = self.client.get(public_url())

        self.assertEqual(admin.headers["X-Robots-Tag"], "noindex, nofollow")
        self.assertIn("script-src 'self' 'unsafe-inline'", admin.headers["Content-Security-Policy-Report-Only"])
        self.assertIn("default-src 'none'", public.headers["Content-Security-Policy-Report-Only"])

    def test_our_own_header_auth_is_off_by_default(self):
        from django.conf import settings

        self.assertFalse(settings.REMOTE_USER_HEADER_AUTH)
        self.assertNotIn("rpc.auth.AdminOnlyRemoteUserMiddleware", settings.MIDDLEWARE)
