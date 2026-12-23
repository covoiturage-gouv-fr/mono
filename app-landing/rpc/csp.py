from django.conf import settings


class AdminCspMiddleware:
    """Remplace la politique CSP publique par celle de l'admin sous le chemin de l'admin."""

    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        response = self.get_response(request)
        if request.path_info.startswith(f"/{settings.WAGTAILADMIN_PATH}"):
            # Même mécanisme que les décorateurs csp_override de Django.
            enforce = settings.CSP_ENFORCE
            response._csp_config = settings.CSP_ADMIN if enforce else {}
            response._csp_ro_config = {} if enforce else settings.CSP_ADMIN
        return response
