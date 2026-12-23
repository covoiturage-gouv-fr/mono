from copy import deepcopy

from sites_conformes.core.blocks.medias import IframeBlock
from wagtail.blocks import ListBlock


def without_iframes(block):
    """Copie du bloc sans iframe, à toute profondeur ; None si le bloc lui-même en est un.

    Les blocs amont sont partagés avec d'autres types de pages : on copie, on ne modifie jamais en place.
    """
    if isinstance(block, IframeBlock):
        return None
    block = deepcopy(block)
    children = getattr(block, "child_blocks", None)
    if children is not None:
        for name, child in list(children.items()):
            clean = without_iframes(child)
            if clean is None:
                del children[name]
            else:
                children[name] = clean
    if isinstance(block, ListBlock):
        block.child_block = without_iframes(block.child_block)
    return block
