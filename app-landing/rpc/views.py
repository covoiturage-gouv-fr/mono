import json
import logging
from urllib.parse import urlsplit

from django.http import HttpResponse, HttpResponseNotAllowed
from django.views.decorators.csrf import csrf_exempt

logger = logging.getLogger("rpc.csp_report")
MAX_REPORT_BYTES = 2 * 1024
CONTENT_TYPES = {"application/csp-report", "application/reports+json", "application/json"}
# Champ retenu -> clés possibles (format historique, API Reporting).
FIELDS = {
    "document-uri": ("document-uri", "documentURL"),
    "blocked-uri": ("blocked-uri", "blockedURL"),
    "directive": ("effective-directive", "effectiveDirective", "violated-directive"),
}
URI_FIELDS = {"document-uri", "blocked-uri"}


def strip_url_params(value):
    parts = urlsplit(value)
    if not (parts.scheme and parts.netloc):
        return value
    return f"{parts.scheme}://{parts.netloc}{parts.path}"


def retained_fields(report):
    if isinstance(report, list):
        report = report[0] if report else {}
    if isinstance(report, dict):
        report = report.get("csp-report") or report.get("body") or report
    if not isinstance(report, dict):
        return {}
    kept = {}
    for name, keys in FIELDS.items():
        value = next((report[k] for k in keys if isinstance(report.get(k), str)), None)
        if value is not None:
            kept[name] = strip_url_params(value) if name in URI_FIELDS else value
    return kept


@csrf_exempt
def csp_report(request):
    if request.method != "POST":
        return HttpResponseNotAllowed(["POST"])
    if request.content_type not in CONTENT_TYPES:
        return HttpResponse(status=415)
    body = request.read(MAX_REPORT_BYTES)
    try:
        report = json.loads(body)
    except ValueError:
        logger.warning("rapport CSP illisible")
        return HttpResponse(status=204)
    # %r échappe les retours à la ligne : le rapport (non fiable) ne peut pas forger de lignes de journal.
    logger.warning("Violation CSP : %r", retained_fields(report))
    return HttpResponse(status=204)
