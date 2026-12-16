from django.http import HttpResponse


class HealthzMiddleware:
    """Sonde k8s : répond avant la vérification du Host (IP du pod) et la redirection https."""

    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        if request.path == "/healthz":
            return HttpResponse("ok", content_type="text/plain")
        return self.get_response(request)
