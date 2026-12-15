import logging

from django.http import HttpResponse, HttpResponseNotAllowed
from django.views.decorators.csrf import csrf_exempt

logger = logging.getLogger("rpc.csp_report")
MAX_REPORT_BYTES = 8 * 1024


@csrf_exempt
def csp_report(request):
    if request.method != "POST":
        return HttpResponseNotAllowed(["POST"])
    body = request.read(MAX_REPORT_BYTES)
    # %r échappe les retours à la ligne : le rapport (non fiable) ne peut pas forger de lignes de journal.
    logger.warning("Violation CSP : %r", body.decode("utf-8", errors="replace"))
    return HttpResponse(status=204)
