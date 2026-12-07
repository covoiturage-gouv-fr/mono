import { ApiError, apiErrorMessage, parseBody, requestSignal, signalUnauthorized, toUserError } from "@/hooks/useApi";

// Mutation JSON commune : 401 signalé, erreurs HTTP et réseau traduites en français. Renvoie le corps JSON, s'il y en a un.
export async function send<T = undefined>(
  method: "POST" | "PUT" | "DELETE",
  url: string,
  body?: unknown,
  errorMessage: (status: number, body: unknown) => string = apiErrorMessage,
): Promise<T> {
  try {
    const response = await fetch(url, {
      method,
      credentials: "include",
      headers: { "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: requestSignal(),
    });
    const parsed = parseBody(await response.text());
    if (!response.ok) {
      if (response.status === 401) signalUnauthorized();
      throw new ApiError(errorMessage(response.status, parsed), response.status);
    }
    return parsed as T;
  } catch (e) {
    throw toUserError(e);
  }
}
