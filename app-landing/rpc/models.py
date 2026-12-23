from sites_conformes.core.abstract import SitesFacilesBasePage
from sites_conformes.core.blocks.core import STREAMFIELD_COMMON_BLOCKS
from wagtail.fields import StreamField

from .blocks import AttestationFormBlock
from .sanitize import without_iframes


BODY_BLOCKS = [(name, without_iframes(block)) for name, block in STREAMFIELD_COMMON_BLOCKS]
BODY_BLOCKS = [(name, block) for name, block in BODY_BLOCKS if block is not None]


class RpcPage(SitesFacilesBasePage):
    """Page éditoriale dont le corps mélange blocs DSFR standards et blocs RPC."""

    body = StreamField(
        BODY_BLOCKS + [("attestation_form", AttestationFormBlock())],
        blank=True,
        use_json_field=True,
        collapsed=True,
    )

    # SitesFacilesBasePage ne fournit pas de gabarit : on réutilise celui des pages de contenu.
    template = "sites_conformes_core/content_page.html"

    class Meta:
        verbose_name = "Page RPC"
