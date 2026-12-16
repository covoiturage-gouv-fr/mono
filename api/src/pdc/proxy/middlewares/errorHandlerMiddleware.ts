import { taggedLogger } from "@/lib/logger/tagged.ts";
import { problemFromError, type ProblemSlug, sendProblem, wantsProblem } from "../helpers/problemDetails.ts";
import { requestPath, routePattern } from "./requestRoute.ts";
import type { NextFunction, Request, Response } from "dep:express";
import { STATUS_CODES } from "node:http";

const RETRY_AFTER_SECONDS = 5;
const httpLog = taggedLogger("[http]", { maxLength: 512 });

// error handler - !! keep the next argument !!
// otherwise Express doesn't use it as error handler
// https://expressjs.com/en/guide/error-handling.html
export function errorHandlerMiddleware(
  err: Error,
  _req: Request,
  res: Response,
  _next: NextFunction,
): void {
  // Les exceptions ILOS portent leur propre statut : s'y fier d'abord, la correspondance par
  // message ci-dessous ne couvre pas tous les cas (« Invalid Request » retombait en 500).
  const declared = (err as { httpCode?: number }).httpCode;
  let code: number = typeof declared === "number" ? declared : 0;

  if (code) {
    return respond(err, res, _req, code);
  }

  // Seules les erreurs client d'Express et de body-parser (expose, ou chemin mal encodé) gardent leur 4xx.
  const { status, statusCode, expose } = err as { status?: unknown; statusCode?: unknown; expose?: unknown };
  const clientStatus = Number(status ?? statusCode);
  if ((expose === true || err.name === "URIError") && clientStatus >= 400 && clientStatus < 500) {
    const generic = STATUS_CODES[clientStatus];
    return respond(
      err,
      res,
      _req,
      clientStatus,
      generic,
      generic,
      clientStatus === 400 ? "invalid-request" : undefined,
    );
  }

  switch (err.message) {
    case "Bad Request Error":
    case "Bad Request":
    case "Validation Error":
    case "Validation":
      code = 400;
      break;

    case "Unauthorized Error":
    case "Unauthorized":
      code = 401;
      break;

    case "Forbidden Error":
    case "Forbidden":
      code = 403;
      break;

    case "Not Found Error":
    case "Not Found":
      code = 404;
      break;

    case "Conflict Error":
    case "Conflict":
      code = 409;
      break;

    case "Too Many Requests Error":
    case "Too Many Requests":
      code = 429;
      break;

    case "Internal Server Error":
      code = 500;
      break;

    default:
      code = 500;
  }

  return respond(err, res, _req, code);
}

function respond(
  err: Error,
  res: Response,
  _req: Request,
  code: number,
  message?: string,
  data?: string,
  slug?: ProblemSlug,
): void {
  try {
    // Jamais err.message : il peut contenir des données personnelles.
    const body = Array.isArray(_req.body) ? _req.body.at(-1) : _req.body;
    // 503 = dépendance indisponible, pas une erreur applicative
    httpLog[code >= 500 && code !== 503 ? "error" : "warn"]("error", {
      status: code,
      error: err.name && err.name !== "Error" ? err.name : err.constructor.name,
      method: _req.method,
      route: requestPath(_req),
      route_pattern: routePattern(_req),
      rpc: typeof body?.method === "string" ? body.method : undefined,
    });
  } catch {
    // ignore
  }

  if (res.headersSent) return;

  if (code === 503) res.set("Retry-After", String(RETRY_AFTER_SECONDS));

  if (wantsProblem(_req)) {
    // Seules les exceptions ILOS (httpCode déclaré) portent un type et un détail ; le reste suit le statut.
    const declared = (err as { httpCode?: number }).httpCode ? err : { httpCode: code };
    return sendProblem(res, problemFromError(declared, { slug }));
  }

  // Hide internal error details from clients on 500 responses
  const isInternal = code === 500;
  res.status(code).json({
    id: 1,
    jsonrpc: "2.0",
    error: {
      code,
      data: isInternal ? "Error" : data ?? err.name,
      message: isInternal ? "Internal Server Error" : message ?? err.message,
    },
  });
}
