const SENSITIVE_HEADERS = ["authorization", "cookie"];

type SentryRequest = { headers?: Record<string, string>; cookies?: unknown; data?: unknown };

export function scrubRequest<T extends { request?: SentryRequest }>(event: T): T {
  const request = event.request;
  if (!request) return event;
  delete request.cookies;
  delete request.data;
  if (request.headers) {
    for (const name of Object.keys(request.headers)) {
      if (SENSITIVE_HEADERS.includes(name.toLowerCase())) delete request.headers[name];
    }
  }
  return event;
}

// Seules les erreurs serveur (>= 500) sont remontées ; les 4xx sont du bruit client.
export function shouldHandleError(
  error: Error & { httpCode?: unknown; status?: unknown; statusCode?: unknown },
): boolean {
  return Number(error.httpCode ?? error.status ?? error.statusCode ?? 500) >= 500;
}
