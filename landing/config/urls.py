from django.conf import settings
from django.conf.urls.i18n import i18n_patterns
from django.conf.urls.static import static
from django.http import HttpResponse
from django.urls import include, path
from django.views.generic.base import RedirectView
from rpc.auth import ProxyLogoutView
from wagtail.admin import urls as wagtailadmin_urls
from wagtail.api.v2.router import WagtailAPIRouter
from wagtail.api.v2.views import PagesAPIViewSet
from wagtail.contrib.sitemaps.views import sitemap
from wagtail.documents import urls as wagtaildocs_urls

# Le menu « utilisateur » de Sites Conformes sur les pages publiques renvoie vers cette API (espace de noms wagtailapi).
api_router = WagtailAPIRouter("wagtailapi")
api_router.register_endpoint("pages", PagesAPIViewSet)

urlpatterns = [
    path("healthz", lambda request: HttpResponse("ok", content_type="text/plain")),
    path("api/v2/", api_router.urls),
    path("sitemap.xml", sitemap, name="xml_sitemap"),
    path(f"{settings.WAGTAILADMIN_PATH}logout/", ProxyLogoutView.as_view(), name="wagtailadmin_logout"),
    path(settings.WAGTAILADMIN_PATH, include(wagtailadmin_urls)),
    path("documents/", include(wagtaildocs_urls)),
    path("favicon.ico", RedirectView.as_view(url="/static/dsfr/dist/favicon/favicon.ico", permanent=True)),
]

urlpatterns += static(settings.MEDIA_URL, document_root=settings.MEDIA_ROOT)

urlpatterns += i18n_patterns(
    path("", include("sites_conformes.core.urls")),
    prefix_default_language=False,
)
