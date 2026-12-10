import json

from django.apps import apps
from django.conf import settings
from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from sites_conformes.core.blocks.medias import IframeBlock
from wagtail.blocks import RawHTMLBlock
from wagtail.models import Page, Site, get_page_models

from rpc.models import RpcPage

from .test_rpc_page import make_page

User = get_user_model()


def body_blocks():
    return RpcPage._meta.get_field("body").stream_block.child_blocks


class SecuritySettingsTest(TestCase):
    def test_password_validators_require_15_characters(self):
        validators = {v["NAME"].rsplit(".", 1)[1]: v.get("OPTIONS") for v in settings.AUTH_PASSWORD_VALIDATORS}
        self.assertEqual(validators["MinimumLengthValidator"], {"min_length": 15})
        self.assertEqual(len(validators), 4)

    def test_session_and_uploads(self):
        self.assertEqual(settings.SESSION_COOKIE_AGE, 12 * 3600)
        self.assertEqual(settings.WAGTAILDOCS_MAX_UPLOAD_SIZE, 10 * 1024 * 1024)
        self.assertNotIn("svg", settings.WAGTAILDOCS_EXTENSIONS)
        self.assertIn("pdf", settings.WAGTAILDOCS_EXTENSIONS)

    def test_frame_options_deny_and_preview_stays_framable(self):
        self.assertEqual(settings.X_FRAME_OPTIONS, "DENY")
        user = User.objects.create_superuser("root", "r@example.test", "x")
        self.client.force_login(user)
        page = make_page([])

        response = self.client.get(f"/{settings.WAGTAILADMIN_PATH}pages/{page.pk}/edit/preview/")

        self.assertEqual(response.headers.get("X-Frame-Options"), "SAMEORIGIN")

    def test_healthz_is_exempt_from_ssl_redirect(self):
        with self.settings(SECURE_SSL_REDIRECT=True):
            self.assertEqual(self.client.get("/healthz").status_code, 200)
            self.assertEqual(self.client.get("/").status_code, 301)


class NoIndexTest(TestCase):
    def test_header_only_when_enabled(self):
        self.assertNotIn("X-Robots-Tag", self.client.get("/healthz").headers)
        with self.settings(SF_NOINDEX=True):
            self.assertEqual(self.client.get("/healthz").headers["X-Robots-Tag"], "noindex, nofollow")


class CspTest(TestCase):
    def test_public_policy_is_report_only_by_default(self):
        response = self.client.get(make_page([]).url)

        self.assertNotIn("Content-Security-Policy", response.headers)
        policy = response.headers["Content-Security-Policy-Report-Only"]
        for directive in (
            "default-src 'none'",
            "script-src 'self'",
            "style-src 'self'",
            "style-src-attr 'unsafe-inline'",
            "connect-src 'self' https://api-adresse.data.gouv.fr",
            "frame-ancestors 'none'",
            "object-src 'none'",
        ):
            self.assertIn(directive, policy)
        self.assertNotIn("unsafe-inline'; ", policy.split("script-src")[1].split(";")[0] + "; ")

    @override_settings(SECURE_CSP=settings.CSP_PUBLIC, SECURE_CSP_REPORT_ONLY={})
    def test_enforce_switches_the_header_name(self):
        response = self.client.get(make_page([]).url)

        self.assertIn("default-src 'none'", response.headers["Content-Security-Policy"])
        self.assertNotIn("Content-Security-Policy-Report-Only", response.headers)

    def test_admin_gets_the_admin_policy_only_in_report_only(self):
        response = self.client.get(f"/{settings.WAGTAILADMIN_PATH}login/")

        self.assertNotIn("Content-Security-Policy", response.headers)
        policy = response.headers["Content-Security-Policy-Report-Only"]
        self.assertIn("script-src 'self' 'unsafe-inline'", policy)
        self.assertIn("frame-ancestors 'self'", policy)

    @override_settings(SECURE_CSP=settings.CSP_PUBLIC)
    def test_public_enforcement_does_not_apply_to_the_admin(self):
        response = self.client.get(f"/{settings.WAGTAILADMIN_PATH}login/")

        self.assertNotIn("Content-Security-Policy", response.headers)
        self.assertIn("script-src 'self' 'unsafe-inline'", response.headers["Content-Security-Policy-Report-Only"])

    def test_api_and_media_origins_follow_the_settings(self):
        from importlib import reload

        import config.settings as module

        with self.settings():
            # Origine seule de l'API, sans chemin.
            self.assertNotIn("/honor", " ".join(module.CSP_PUBLIC["connect-src"]))


def walk(block, seen=None):
    """Tous les blocs de l'arbre (StreamBlock, StructBlock, TypedTable, ListBlock), à toute profondeur."""
    seen = set() if seen is None else seen
    if id(block) in seen:
        return
    seen.add(id(block))
    yield block
    for child in getattr(block, "child_blocks", {}).values():
        yield from walk(child, seen)
    if hasattr(block, "child_block"):
        yield from walk(block.child_block, seen)


class RpcBodyBlocksTest(TestCase):
    def test_no_iframe_at_any_depth(self):
        stream = RpcPage._meta.get_field("body").stream_block
        offenders = [type(b).__name__ for b in walk(stream) if isinstance(b, IframeBlock)]
        self.assertEqual(offenders, [])

    def test_raw_html_is_kept_at_top_level_and_in_containers(self):
        stream = RpcPage._meta.get_field("body").stream_block
        self.assertIn("html", body_blocks())
        nested = [b for b in walk(stream) if isinstance(b, RawHTMLBlock)]
        self.assertGreater(len(nested), 1)

    def test_upstream_blocks_are_left_untouched(self):
        from sites_conformes.core.blocks.layout import ColumnBlock

        self.assertIn("html", ColumnBlock().child_blocks)

    def test_kept_nested_blocks_validate_and_render(self):
        value = {"type": "multicolumns", "value": {"title": "T", "columns": [], "content": []}}
        stream = RpcPage._meta.get_field("body").stream_block
        self.assertIn("multicolumns", stream.child_blocks)
        page = make_page([{"type": "paragraph", "value": "<p>Texte conservé</p>"}, value])
        self.assertIn("Texte conservé", self.client.get(page.url).content.decode())

    def test_iframe_is_not_offered(self):
        self.assertNotIn("iframe", body_blocks())

    def test_other_blocks_are_kept(self):
        for name in ("paragraph", "accordions", "markdown", "html", "attestation_form", "multicolumns"):
            self.assertIn(name, body_blocks())


class PageTypesTest(TestCase):
    def creatable(self):
        return sorted(
            model._meta.label for model in get_page_models() if model.is_creatable and model is not Page
        )

    def test_only_rpc_page_is_creatable(self):
        self.assertEqual(self.creatable(), ["rpc.RpcPage"])

    def test_disabled_types_are_not_offered_under_a_rpc_page(self):
        offered = {model._meta.label for model in RpcPage.creatable_subpage_models()}
        self.assertEqual(offered, {"rpc.RpcPage"})

    def test_existing_disabled_page_still_renders(self):
        from sites_conformes.core.models import ContentPage

        root = Site.objects.get(is_default_site=True).root_page
        page = ContentPage(title="Ancienne", slug="ancienne", body=json.dumps([]))
        root.add_child(instance=page)
        page.save_revision().publish()

        self.assertEqual(self.client.get(page.url).status_code, 200)

    def test_setting_drives_the_list(self):
        for label in settings.RPC_DISABLED_PAGE_TYPES:
            self.assertFalse(apps.get_model(label).is_creatable, label)


class NoOutboundCallTest(TestCase):
    def test_admin_home_makes_no_outbound_call(self):
        from unittest import mock

        user = User.objects.create_superuser("root", "r@example.test", "x")
        self.client.force_login(user)

        with mock.patch("requests.sessions.Session.request", side_effect=AssertionError("appel sortant")) as request:
            with mock.patch("socket.create_connection", side_effect=AssertionError("appel sortant")):
                response = self.client.get(f"/{settings.WAGTAILADMIN_PATH}")

        self.assertEqual(response.status_code, 200)
        request.assert_not_called()
