from django.apps import AppConfig, apps
from django.conf import settings


class RpcConfig(AppConfig):
    name = "rpc"
    verbose_name = "RPC"

    def ready(self):
        # Les pages existantes de ces types restent servies ; on n'en crée plus.
        for label in settings.RPC_DISABLED_PAGE_TYPES:
            apps.get_model(label).is_creatable = False
