import { middleware } from "#/ilos/common/meta.ts";
import {
  type ContextType,
  ForbiddenException,
  InvalidRequestException,
  type MiddlewareInterface,
  type ParamsType,
  UnauthorizedException,
} from "#/ilos/common/index.ts";
import { get } from "#/lib/object/index.ts";
import type { NextFunction } from "#/ilos/common/index.ts";
import type { ConfiguredMiddleware } from "../interfaces.ts";

export class EnforceOperatorMiddleware implements MiddlewareInterface<void> {
  static readonly ilos = middleware();

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
  ): Promise<void> {
    // Sentinelle unique : comparer à `Symbol("...")` crée un nouveau symbole à chaque appel,
    // l'égalité était donc toujours fausse et les trois gardes ci-dessous ne s'exécutaient jamais.
    const NOT_FOUND = Symbol("not found");
    const role = get(context, "call.user.role", NOT_FOUND);
    const context_id = get(context, "call.user.operator_id", NOT_FOUND);
    const params_id = get(params, "operator_id", NOT_FOUND);

    if (role === NOT_FOUND) {
      throw new UnauthorizedException("User role is required");
    }

    // If the user is a registry admin, we don't need to enforce an operator ID
    if (typeof role === "string" && role === "registry.admin") {
      if (params_id === NOT_FOUND) {
        throw new InvalidRequestException("Operator ID is required in the request parameters");
      }

      return next(params, context);
    }

    if (context_id === NOT_FOUND) {
      throw new UnauthorizedException("Operator ID is required in the session context");
    }

    if (typeof context_id !== "number" || !Number.isInteger(context_id) || context_id <= 0) {
      throw new ForbiddenException("Invalid operator ID in the session context");
    }

    if (Number(params.operator_id) !== context_id) {
      throw new ForbiddenException(`Operator ID mismatch: expected ${String(context_id)}, got ${params.operator_id}`);
    }

    return next(params, context);
  }
}

const alias = "enforce.operator";
export const enforceOperatorMiddlewareBinding = [alias, EnforceOperatorMiddleware];
export function enforceOperatorMiddleware(): ConfiguredMiddleware<void> {
  return [alias, undefined];
}
