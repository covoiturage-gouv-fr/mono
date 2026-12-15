import json
import re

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


class PermissionsPolicyTest(TestCase):
    def test_sensitive_features_are_disabled_on_pages_and_admin(self):
        for url in (make_page([]).url, f"/{settings.WAGTAILADMIN_PATH}login/"):
            self.assertEqual(
                self.client.get(url).headers["Permissions-Policy"],
                "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
            )


class NoIndexTest(TestCase):
    def test_header_only_when_enabled(self):
        self.assertNotIn("X-Robots-Tag", self.client.get("/favicon.ico").headers)
        with self.settings(SF_NOINDEX=True):
            self.assertEqual(self.client.get("/favicon.ico").headers["X-Robots-Tag"], "noindex, nofollow")


PUBLIC_REPORT_ONLY = {"SECURE_CSP": {}, "SECURE_CSP_REPORT_ONLY": settings.CSP_PUBLIC, "CSP_ENFORCE": False}
PUBLIC_ENFORCED = {"SECURE_CSP": settings.CSP_PUBLIC, "SECURE_CSP_REPORT_ONLY": {}, "CSP_ENFORCE": True}


class CspTest(TestCase):
    @override_settings(**PUBLIC_REPORT_ONLY)
    def test_public_policy_in_report_only_mode(self):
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

    @override_settings(**PUBLIC_ENFORCED)
    def test_enforce_switches_the_header_name_and_reports(self):
        response = self.client.get(make_page([]).url)

        policy = response.headers["Content-Security-Policy"]
        self.assertIn("default-src 'none'", policy)
        self.assertIn("report-uri /csp-report", policy)
        self.assertNotIn("Content-Security-Policy-Report-Only", response.headers)

    @override_settings(**PUBLIC_REPORT_ONLY)
    def test_admin_gets_the_admin_policy_in_report_only_when_not_enforced(self):
        response = self.client.get(f"/{settings.WAGTAILADMIN_PATH}login/")

        self.assertNotIn("Content-Security-Policy", response.headers)
        policy = response.headers["Content-Security-Policy-Report-Only"]
        self.assertIn("script-src 'self' 'unsafe-inline'", policy)
        self.assertIn("frame-ancestors 'self'", policy)

    @override_settings(**PUBLIC_ENFORCED)
    def test_admin_gets_the_admin_policy_enforced_when_enforcing(self):
        response = self.client.get(f"/{settings.WAGTAILADMIN_PATH}login/")

        policy = response.headers["Content-Security-Policy"]
        self.assertIn("script-src 'self' 'unsafe-inline'", policy)
        self.assertIn("form-action 'self'", policy)
        self.assertIn("report-uri /csp-report", policy)
        self.assertNotIn("default-src 'none'", policy)
        self.assertNotIn("Content-Security-Policy-Report-Only", response.headers)

    def test_api_and_media_origins_follow_the_settings(self):
        with self.settings():
            # Origine seule de l'API, sans chemin.
            self.assertNotIn("/honor", " ".join(settings.CSP_PUBLIC["connect-src"]))


class CspReportTest(TestCase):
    def test_post_is_logged_and_answers_204(self):
        with self.assertLogs("rpc.csp_report", "WARNING") as logs:
            response = self.client.post("/csp-report", data='{"csp-report": {}}', content_type="application/csp-report")

        self.assertEqual(response.status_code, 204)
        self.assertIn("Violation CSP", logs.output[0])

    def test_only_post_is_accepted(self):
        self.assertEqual(self.client.get("/csp-report").status_code, 405)

    def test_csrf_is_not_required(self):
        from django.test import Client

        response = Client(enforce_csrf_checks=True).post("/csp-report", data="{}", content_type="application/json")

        self.assertEqual(response.status_code, 204)

    def post_report(self, payload, content_type="application/csp-report"):
        data = payload if isinstance(payload, str) else json.dumps(payload)
        with self.assertLogs("rpc.csp_report", "WARNING") as logs:
            response = self.client.post("/csp-report", data=data, content_type=content_type)
        return response, logs.output[0]

    def test_oversized_body_is_truncated_in_the_log(self):
        _, line = self.post_report("a" * 50_000, "application/json")

        self.assertLess(len(line), 500)

    def test_newlines_cannot_forge_log_lines(self):
        report = {"csp-report": {"document-uri": "x\nINFO fake"}}
        _, line = self.post_report(report)

        self.assertNotIn("\n", line)

    def test_other_content_types_are_rejected_with_415(self):
        for content_type in ("text/plain", "application/x-www-form-urlencoded"):
            response = self.client.post("/csp-report", data="{}", content_type=content_type)
            self.assertEqual(response.status_code, 415)

    def test_content_type_parameters_are_ignored(self):
        response, _ = self.post_report({"csp-report": {}}, "application/csp-report; charset=utf-8")

        self.assertEqual(response.status_code, 204)

    def test_query_string_and_fragment_are_stripped(self):
        report = {
            "csp-report": {
                "document-uri": "https://rpc.example/page?token=secret#frag",
                "blocked-uri": "https://evil.example/x.js?k=v",
                "violated-directive": "script-src",
            }
        }
        _, line = self.post_report(report)

        self.assertNotIn("secret", line)
        self.assertNotIn("k=v", line)
        self.assertNotIn("frag", line)
        self.assertIn("https://rpc.example/page", line)
        self.assertIn("https://evil.example/x.js", line)

    def test_non_url_values_are_kept(self):
        _, line = self.post_report({"csp-report": {"blocked-uri": "inline", "effective-directive": "script-src"}})

        self.assertIn("inline", line)
        self.assertIn("script-src", line)

    def test_only_retained_fields_are_logged(self):
        report = {"csp-report": {"blocked-uri": "inline", "script-sample": "alert(1)", "referrer": "https://r.example/"}}
        _, line = self.post_report(report)

        self.assertNotIn("alert(1)", line)
        self.assertNotIn("r.example", line)

    def test_reporting_api_list_shape_is_handled(self):
        report = [
            {
                "type": "csp-violation",
                "body": {
                    "documentURL": "https://rpc.example/p?q=1",
                    "blockedURL": "eval",
                    "effectiveDirective": "script-src-elem",
                    "sample": "secret-sample",
                },
            }
        ]
        _, line = self.post_report(report, "application/reports+json")

        self.assertIn("https://rpc.example/p", line)
        self.assertIn("eval", line)
        self.assertIn("script-src-elem", line)
        self.assertNotIn("q=1", line)
        self.assertNotIn("secret-sample", line)

    def test_invalid_json_answers_204_with_a_fixed_message(self):
        response, line = self.post_report("{pas du json\nINFO fake", "application/json")

        self.assertEqual(response.status_code, 204)
        self.assertIn("rapport CSP illisible", line)
        self.assertNotIn("fake", line)


class RpcTemplatesCspTest(TestCase):
    def render_page(self):
        from sites_conformes.core.models import CmsDsfrConfig, CustomScriptsSettings

        site = Site.objects.get(is_default_site=True)
        config = CmsDsfrConfig.for_site(site)
        config.notice_title = "<p>Info</p>"
        config.notice_is_collapsible = True
        config.show_share_links = True
        config.share_links_content_pages = True
        for name in ("facebook", "twitter", "linkedin", "email", "clipboard"):
            setattr(config, f"share_links_{name}", True)
        config.save()
        scripts = CustomScriptsSettings.for_site(site)
        scripts.use_tarteaucitron = True
        scripts.save()
        return self.client.get(make_page([]).url).content.decode()

    def test_upstream_inline_handlers_and_scripts_are_overridden(self):
        content = self.render_page()

        self.assertNotRegex(content, r"(?i)<[^>]+\son\w+\s*=")
        self.assertEqual(re.findall(r"<script(?![^>]*\bsrc=)[^>]*>", content), [])
        for expected in ("data-share-popup", "rpc/js/share.js", "rpc/js/notice.js", "rpc/js/cookie-banner.js"):
            self.assertIn(expected, content)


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
