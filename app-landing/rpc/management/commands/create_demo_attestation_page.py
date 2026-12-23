from django.core.management.base import BaseCommand
from wagtail.models import Site

from rpc.models import RpcPage

PARENT_TITLE = "Attestation sur l'honneur de covoiturage"
PRIVATE = ("secteur-prive", "Attestation sur l'honneur – salarié du secteur privé", "prive")
PUBLIC = ("secteur-public", "Attestation sur l'honneur – agent du secteur public", "public")
LEGACY_PUBLIC_SLUG = "attestation-public"
MOBILITY_FAQ_URL = "https://www.ecologie.gouv.fr/politiques-publiques/faq-forfait-mobilites-durables-fmd"

FMD = (
    "<p>Le forfait mobilités durables permet aux employeurs des secteurs privé et public de prendre en charge "
    "les frais de déplacement de leurs salariés sur leur trajet domicile-travail effectué avec des modes "
    "alternatifs à la voiture individuelle thermique, notamment en covoiturage.</p>"
    "<p>Le forfait mobilités durables est exonéré de cotisations sociales pour l'employeur et d'impôts sur le "
    "revenu pour le salarié dans les limites suivantes :</p>"
    "<ul>"
    "<li>Soit 300 € par an et par agent du secteur public</li>"
    "<li>Soit 600 € par an et par salarié du secteur privé, dont au maximum 300 € de prime carburant</li>"
    "<li>Soit 900 € par an et par employé du secteur public ou privé au total, pour les employés bénéficiant "
    "également de la prise en charge de leur titre d'abonnement aux transports publics ou de location de "
    "services publics de vélos.</li>"
    "</ul>"
    "<p>L’employeur doit pouvoir se procurer, auprès de ses salariés et selon une périodicité au moins annuelle, "
    "une attestation sur l'honneur du salarié ou un justificatif de l’utilisation des modes de transport ouvrant "
    "droit à la prise en charge dans le cadre du « forfait mobilités durables ». Ces modalités sont définies par "
    "des accords d'entreprise.</p>"
    f'<p><a href="{MOBILITY_FAQ_URL}" target="_blank" rel="noopener noreferrer">'
    "Plus d'informations sur le contexte réglementaire</a></p>"
)
HOW_IT_WORKS = (
    "<p>Si les accords entreprise de l'employeur le permettent, il est possible de communiquer une attestation "
    "sur l'honneur.</p>"
    "<ol>"
    "<li>je choisis le formulaire correspondant à mon secteur et je le complète avec les informations me "
    "concernant&nbsp;;</li>"
    "<li>je télécharge l'attestation dûment complétée&nbsp;;</li>"
    "<li>je communique cette attestation auprès de mon employeur.</li>"
    "</ol>"
)
PRIVACY = (
    "<p>L'attestation est générée directement dans votre navigateur : votre nom et vos adresses ne sont envoyés "
    "à aucun serveur du Registre de preuve de covoiturage. Pendant la saisie, un brouillon du formulaire est "
    "conservé dans votre navigateur (<em>localStorage</em>), accessible uniquement par vous, et effacé "
    "dès que vous téléchargez l'attestation.</p>"
    "<p>L'autocomplétion des adresses envoie le texte saisi à "
    '<a href="https://api-adresse.data.gouv.fr" target="_blank" rel="noopener noreferrer">'
    "api-adresse.data.gouv.fr</a> (Base Adresse Nationale).</p>"
    "<p>Le nombre d'attestations téléchargées peut être comptabilisé de manière anonyme, sans aucune donnée "
    "personnelle.</p>"
)
CONTACT = (
    "<p>Contactez-nous : "
    '<a href="mailto:attestation@covoiturage.beta.gouv.fr">attestation@covoiturage.beta.gouv.fr</a></p>'
)


def faq_body(private, public):
    def button(page, text, button_type):
        return ("button", {"link_type": "page", "page": page, "text": text, "button_type": button_type})

    def accordion(title, content):
        return ("accordion", {"title": title, "content": content})

    return [
        (
            "paragraph",
            "<p>Générez votre attestation sur l'honneur de covoiturage pour justifier de vos trajets "
            "domicile-travail auprès de votre employeur. Choisissez le formulaire correspondant à votre situation.</p>",
        ),
        (
            "buttons_list",
            {
                "position": "",
                "buttons": [
                    button(private, "Salarié du secteur privé", "fr-btn"),
                    button(public, "Agent du secteur public", "fr-btn fr-btn--secondary"),
                ],
            },
        ),
        (
            "accordions",
            [
                ("title", "Questions fréquentes"),
                accordion("Qu'est-ce que le forfait mobilités durables ?", FMD),
                accordion("Comment fonctionne l'attestation ?", HOW_IT_WORKS),
                accordion("Que deviennent mes données ?", PRIVACY),
                accordion("Une question, un problème ?", CONTACT),
            ],
        ),
    ]


def ensure_form_page(parent, slug, title, form_type):
    page = RpcPage.objects.child_of(parent).filter(slug=slug).first()
    if page is None:
        page = RpcPage(title=title, slug=slug, body=[("attestation_form", {"form_type": form_type})])
        parent.add_child(instance=page)
        page.save_revision().publish()
    return page


class Command(BaseCommand):
    help = (
        "Crée (si absentes) les pages /attestation/ (FAQ), /attestation/secteur-prive/ et "
        "/attestation/secteur-public/ ; migre l'ancien état (formulaires sur /attestation/ et /attestation-public/)."
    )

    def handle(self, *args, **options):
        root = Site.objects.get(is_default_site=True).root_page
        parent = RpcPage.objects.child_of(root).filter(slug="attestation").first()
        is_new = parent is None
        if is_new:
            parent = RpcPage(title=PARENT_TITLE, slug="attestation", body=[])
            root.add_child(instance=parent)
            parent.save_revision().publish()

        private = ensure_form_page(parent, *PRIVATE)
        public = self.ensure_public(root, parent)

        # Un formulaire sur /attestation/ = ancien état de la démo ; une page déjà éditée n'est pas écrasée.
        if is_new or any(block.block_type == "attestation_form" for block in parent.body):
            parent.body = faq_body(private, public)
            parent.save_revision().publish()
            self.stdout.write("Page /attestation/ : FAQ publiée.")

    def ensure_public(self, root, parent):
        slug, title, form_type = PUBLIC
        if RpcPage.objects.child_of(parent).filter(slug=slug).exists():
            return RpcPage.objects.child_of(parent).get(slug=slug)
        legacy = RpcPage.objects.child_of(root).filter(slug=LEGACY_PUBLIC_SLUG).first()
        if legacy is None:
            return ensure_form_page(parent, slug, title, form_type)

        legacy.move(parent, pos="last-child")
        legacy = RpcPage.objects.get(pk=legacy.pk)
        legacy.slug = slug
        legacy.title = title
        legacy.save_revision().publish()
        # Wagtail crée la redirection /attestation-public/ lors du déplacement.
        self.stdout.write(f"Page /{LEGACY_PUBLIC_SLUG}/ déplacée vers {legacy.url}")
        return legacy
