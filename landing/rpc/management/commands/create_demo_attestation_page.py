from django.core.management.base import BaseCommand
from wagtail.models import Site

from rpc.models import RpcPage

DEMO_PAGES = (
    ("attestation", "Attestation sur l'honneur de covoiturage", "prive"),
    ("attestation-public", "Attestation sur l'honneur de covoiturage (secteur public)", "public"),
)


class Command(BaseCommand):
    help = "Crée (si absentes) les pages RPC publiées contenant les formulaires d'attestation."

    def handle(self, *args, **options):
        root = Site.objects.get(is_default_site=True).root_page
        for slug, title, form_type in DEMO_PAGES:
            if RpcPage.objects.filter(slug=slug).exists():
                self.stdout.write(f"Page /{slug}/ déjà présente.")
                continue
            page = RpcPage(title=title, slug=slug, body=[("attestation_form", {"form_type": form_type})])
            root.add_child(instance=page)
            page.save_revision().publish()
            self.stdout.write(f"Page créée : /{slug}/")
