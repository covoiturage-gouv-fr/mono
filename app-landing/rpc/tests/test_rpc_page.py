import json
import re
from datetime import date
from io import StringIO

from django.conf import settings
from django.core.management import call_command
from django.test import TestCase, override_settings
from wagtail.contrib.redirects.models import Redirect
from wagtail.models import Site

from rpc.models import RpcPage


def make_page(body):
    root = Site.objects.get(is_default_site=True).root_page
    page = RpcPage(title="Attestation", slug="attestation", body=json.dumps(body))
    root.add_child(instance=page)
    page.save_revision().publish()
    return page


FORM_BLOCK = {"type": "attestation_form", "value": {"form_type": "prive"}}
PUBLIC_FORM_BLOCK = {"type": "attestation_form", "value": {"form_type": "public"}}
PUBLIC_FIELDS = (
    "name", "ministry", "rank", "workshare", "year", "mobility", "mobility_date",
    "days", "home_address", "work_address", "certifications", "location",
)  # fmt: skip
ACCORDIONS_BLOCK = {
    "type": "accordions",
    "value": [
        {"type": "title", "value": "Questions fréquentes"},
        {
            "type": "accordion",
            "value": {"title": "Qui peut faire une attestation ?", "content": "<p>Tout salarié.</p>"},
        },
    ],
}


@override_settings(ATTESTATION_API_URL="https://api.example.test")
class RpcPageTest(TestCase):
    def test_page_renders_the_form(self):
        page = make_page([FORM_BLOCK])

        response = self.client.get(page.url)

        self.assertEqual(response.status_code, 200)
        content = response.content.decode()
        for name in ("name", "address", "employer", "workshare", "distance", "days", "location"):
            self.assertIn(f'name="{name}"', content)
        self.assertIn('data-api-url="https://api.example.test"', content)
        self.assertIn("certificate_ltd.pdf", content)
        self.assertIn("rpc/js/form.js", content)

    def test_form_cannot_be_posted_to_the_server_without_javascript(self):
        content = self.client.get(make_page([FORM_BLOCK]).url).content.decode()
        self.assertIn('method="dialog"', content)
        self.assertNotIn('method="post"', content)

    @override_settings(ATTESTATION_API_URL="")
    def test_empty_api_url_renders_an_empty_attribute(self):
        content = self.client.get(make_page([FORM_BLOCK]).url).content.decode()

        self.assertIn('data-api-url=""', content)

    def test_missing_api_url_setting_is_handled(self):
        with self.settings():
            del settings.ATTESTATION_API_URL
            response = self.client.get(make_page([FORM_BLOCK]).url)

        self.assertEqual(response.status_code, 200)
        self.assertIn('data-api-url=""', response.content.decode())

    def test_form_has_accessible_error_containers(self):
        page = make_page([FORM_BLOCK])

        content = self.client.get(page.url).content.decode()

        self.assertIn('aria-describedby="prive-name-error"', content)
        self.assertIn('id="prive-name-error"', content)
        self.assertIn("fr-error-text", content)

    def test_page_mixes_standard_block_and_form(self):
        page = make_page([ACCORDIONS_BLOCK, FORM_BLOCK])

        response = self.client.get(page.url)

        self.assertEqual(response.status_code, 200)
        content = response.content.decode()
        self.assertIn("Qui peut faire une attestation ?", content)
        self.assertIn('name="employer"', content)

    def test_public_page_renders_the_form(self):
        page = make_page([PUBLIC_FORM_BLOCK])

        response = self.client.get(page.url)

        self.assertEqual(response.status_code, 200)
        content = response.content.decode()
        self.assertIn('data-form-type="public"', content)
        self.assertIn("certificate_public.pdf", content)
        self.assertNotIn("certificate_ltd.pdf", content)
        for name in PUBLIC_FIELDS:
            self.assertIn(f'name="{name}"', content)
        for index in range(4, 12):
            self.assertIn(f'value="checkbox_{index}"', content)
        for mobility in ("no", "in", "out"):
            self.assertIn(f'name="mobility" value="{mobility}"', content)
        year = date.today().year
        self.assertIn(f'name="year" value="{year}" checked', content)
        self.assertIn(f'name="year" value="{year - 1}"', content)

    def test_public_form_has_accessible_groups_and_errors(self):
        page = make_page([PUBLIC_FORM_BLOCK])

        content = self.client.get(page.url).content.decode()

        self.assertEqual(content.count("<legend"), 3)
        self.assertIn('aria-describedby="public-name-error"', content)
        self.assertIn('id="public-certifications-error"', content)
        self.assertIn("fr-radio-group", content)
        self.assertIn("fr-checkbox-group", content)

    def test_address_fields_are_comboboxes(self):
        public = self.client.get(make_page([PUBLIC_FORM_BLOCK]).url).content.decode()
        self.assertEqual(public.count("data-address"), 2)
        self.assertIn("rpc/css/autocomplete.css", public)

    def test_private_form_has_one_address_combobox(self):
        private = self.client.get(make_page([FORM_BLOCK]).url).content.decode()
        self.assertEqual(private.count("data-address"), 1)

    def test_two_forms_share_a_page_without_duplicate_ids(self):
        page = make_page([FORM_BLOCK, PUBLIC_FORM_BLOCK])

        content = self.client.get(page.url).content.decode()

        ids = re.findall(r'\bid="([^"]+)"', content)
        self.assertEqual(len(ids), len(set(ids)))
        self.assertIn('data-form-type="prive"', content)
        self.assertIn('data-form-type="public"', content)

    def test_body_override_reaches_the_editor(self):
        form_class = RpcPage.get_edit_handler().get_form_class()
        body_blocks = form_class.base_fields["body"].block.child_blocks

        self.assertIn("attestation_form", body_blocks)
        self.assertIn("accordions", body_blocks)

    def test_project_checks_and_migrations_are_clean(self):
        call_command("check")
        call_command("makemigrations", check=True, dry_run=True, stdout=StringIO())

    def test_demo_command_creates_the_attestation_tree(self):
        call_command("create_demo_attestation_page", stdout=StringIO())

        content = self.client.get("/attestation/").content.decode()
        self.assertNotIn("data-form-type", content)
        self.assertIn('href="/attestation/secteur-prive/"', content)
        self.assertIn('href="/attestation/secteur-public/"', content)
        self.assertIn("Qu&#x27;est-ce que le forfait mobilités durables ?", content.replace("&#39;", "&#x27;"))
        self.assertIn("attestation@covoiturage.beta.gouv.fr", content)
        for slug, form_type in (("secteur-prive", "prive"), ("secteur-public", "public")):
            response = self.client.get(f"/attestation/{slug}/")
            self.assertEqual(response.status_code, 200)
            self.assertIn(f'data-form-type="{form_type}"', response.content.decode())

    def test_demo_command_is_idempotent(self):
        call_command("create_demo_attestation_page", stdout=StringIO())
        call_command("create_demo_attestation_page", stdout=StringIO())

        self.assertEqual(RpcPage.objects.count(), 3)
        self.assertEqual(Redirect.objects.count(), 0)

    def test_demo_command_migrates_the_legacy_pages(self):
        root = Site.objects.get(is_default_site=True).root_page
        legacy = {}
        for slug, form in (("attestation", FORM_BLOCK), ("attestation-public", PUBLIC_FORM_BLOCK)):
            page = RpcPage(title=f"Ancienne {slug}", slug=slug, body=json.dumps([form]))
            root.add_child(instance=page)
            page.save_revision().publish()
            legacy[slug] = page.pk

        call_command("create_demo_attestation_page", stdout=StringIO())
        call_command("create_demo_attestation_page", stdout=StringIO())

        parent = RpcPage.objects.get(pk=legacy["attestation"])
        self.assertEqual(parent.title, "Ancienne attestation")
        self.assertFalse(any(b.block_type == "attestation_form" for b in parent.body))
        moved = RpcPage.objects.get(pk=legacy["attestation-public"])
        self.assertEqual((moved.slug, moved.url), ("secteur-public", "/attestation/secteur-public/"))
        self.assertEqual(moved.title, "Attestation sur l'honneur – agent du secteur public")
        self.assertTrue(moved.live)
        self.assertEqual(RpcPage.objects.count(), 3)
        self.assertFalse(RpcPage.objects.child_of(root).filter(slug="attestation-public").exists())
        response = self.client.get("/attestation-public/")
        self.assertRedirects(response, "/attestation/secteur-public/", status_code=301, fetch_redirect_response=False)
        self.assertEqual(Redirect.objects.filter(old_path="/attestation-public").count(), 1)

    def test_demo_command_keeps_an_edited_faq(self):
        root = Site.objects.get(is_default_site=True).root_page
        page = RpcPage(title="FAQ éditée", slug="attestation", body=json.dumps([ACCORDIONS_BLOCK]))
        root.add_child(instance=page)
        page.save_revision().publish()

        call_command("create_demo_attestation_page", stdout=StringIO())

        content = self.client.get("/attestation/").content.decode()
        self.assertIn("Qui peut faire une attestation ?", content)
        self.assertNotIn("forfait mobilités", content)
