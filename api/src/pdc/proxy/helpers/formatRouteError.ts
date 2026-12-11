import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import { problemFromError } from "./problemDetails.ts";
import { violationMessages } from "./violationMessages.ts";

export { violationMessages };

const log = taggedLogger("[http]");

type RouteError = { httpCode?: number; rpcError?: { data?: unknown }; message?: string; stack?: string };

// asProblem (v3.5+) : corps RFC 9457 à la place de l'enveloppe JSON-RPC ou du corps brut.
export function formatRouteError(
  e: unknown,
  rpcAnswerOnFailure: boolean,
  asProblem = false,
): { status: number; body: unknown } {
  const err = (typeof e === "object" && e !== null ? e : {}) as RouteError;
  const status = err.httpCode || 500;

  if (status >= 500) {
    log.error("route failed", { status, error: errorCode(e) });
    if (asProblem) {
      const body = problemFromError(e);
      return { status: body.status, body };
    }
    const message = status === 503 ? "Service momentanément indisponible" : "Internal Server Error";
    return {
      status,
      body: rpcAnswerOnFailure
        ? { jsonrpc: "2.0", id: 1, error: { code: status, data: "Error", message } }
        : { error: message },
    };
  }

  if (asProblem) {
    const body = problemFromError(e);
    return { status: body.status, body };
  }

  const violations = violationMessages(err.rpcError?.data);

  if (rpcAnswerOnFailure) {
    const rpcError = err.rpcError ? { ...err.rpcError, data: violations } : { message: err.message };
    return { status, body: { jsonrpc: "2.0", id: 1, error: rpcError } };
  }
  return { status, body: violations ?? { error: err.message ?? "An unexpected error occurred." } };
}
