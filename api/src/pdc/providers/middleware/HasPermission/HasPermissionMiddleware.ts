import {
  type ContextType,
  ForbiddenException,
  InvalidParamsException,
  middleware,
  type MiddlewareInterface,
  type ParamsType,
  type ResultType,
} from "#/ilos/common/index.ts";
import { get } from "#/lib/object/index.ts";
import type { NextFunction } from "#/ilos/common/index.ts";
import type { ConfiguredMiddleware } from "../interfaces.ts";

/**
 * Check if user has all listed permission
 */
export class HasPermissionMiddleware implements MiddlewareInterface<HasPermissionMiddlewareParams> {
  static readonly ilos = middleware();

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
    neededPermissions: HasPermissionMiddlewareParams,
  ): Promise<ResultType> {
    if (!Array.isArray(neededPermissions) || neededPermissions.length === 0) {
      throw new InvalidParamsException("No permissions defined");
    }

    const permissions = get<ContextType, string[]>(context, "call.user.permissions", []) as string[];

    if (permissions.length === 0) {
      throw new ForbiddenException("Invalid permissions");
    }

    const pass = neededPermissions.reduce(
      (p, c) => p && (permissions || []).indexOf(c) > -1,
      true,
    );

    if (!pass) {
      throw new ForbiddenException("Invalid permissions");
    }

    return next(params, context);
  }
}

export type HasPermissionMiddlewareParams = string[];

const alias = "has_permission";

export const hasPermissionMiddlewareBinding = [alias, HasPermissionMiddleware];

/**
 * Define allowed permissions to access the handler.
 *
 * User's permissions are extracted from context.user.permissions. The list
 * must contain permissions from the middleware configuration.
 *
 * @param params - list of allowed permissions
 */
export function hasPermissionMiddleware(
  ...params: HasPermissionMiddlewareParams
): ConfiguredMiddleware<HasPermissionMiddlewareParams> {
  return [alias, params];
}
