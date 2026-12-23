from datetime import date

from django.conf import settings
from django.templatetags.static import static
from wagtail import blocks

# Un type d'attestation = un libellé, un gabarit de formulaire et un modèle PDF.
FORM_TYPES = {
    "prive": {"label": "Salarié du secteur privé", "pdf": "rpc/pdf/certificate_ltd.pdf"},
    "public": {"label": "Salarié du secteur public", "pdf": "rpc/pdf/certificate_public.pdf"},
}


class AttestationFormBlock(blocks.StructBlock):
    """Formulaire d'attestation sur l'honneur ; le PDF est généré dans le navigateur."""

    form_type = blocks.ChoiceBlock(
        label="Type d'attestation",
        choices=[(key, form["label"]) for key, form in FORM_TYPES.items()],
        default="prive",
    )

    class Meta:
        icon = "form"
        label = "Attestation sur l'honneur"
        template = "rpc/blocks/attestation_form.html"

    def get_context(self, value, parent_context=None):
        context = super().get_context(value, parent_context=parent_context)
        form_type = value["form_type"]
        context["form_template"] = f"rpc/blocks/attestation_form_{form_type}.html"
        # Deux formulaires peuvent cohabiter sur une page : les id sont préfixés par le type.
        context["id_prefix"] = f"{form_type}-"
        context["current_year"] = date.today().year
        context["previous_year"] = date.today().year - 1
        context["api_url"] = getattr(settings, "ATTESTATION_API_URL", "")
        context["pdf_template_url"] = static(FORM_TYPES[form_type]["pdf"])
        return context
