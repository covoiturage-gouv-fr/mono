import {
  type ContextType,
  ForbiddenException,
  middleware,
  type MiddlewareInterface,
  type ParamsType,
  type ResultType,
} from "#/ilos/common/index.ts";
import { get } from "#/lib/object/index.ts";
import type { ConfiguredMiddleware } from "#/pdc/providers/middleware/interfaces.ts";
import type { NextFunction } from "#/ilos/common/index.ts";

// Un identifiant de périmètre soumis par l'appelant, avant le passage en tableau.
function asIds(value: unknown): number[] {
  if (value == null) return [];
  return (Array.isArray(value) ? value : [value]).map(Number).filter((n) => !Number.isNaN(n));
}

// Périmètre demandé = absent ou celui de la session ; les rôles registry.* ne sont pas concernés.
export class OwnScopeGuardMiddleware implements MiddlewareInterface {
  static readonly ilos = middleware();

  async process(params: ParamsType, context: ContextType, next: NextFunction): Promise<ResultType> {
    const role = String(get(context, "call.user.role", ""));
    const scopes = [
      { field: "operator_id", prefix: "operator.", label: "opérateur" },
      { field: "territory_id", prefix: "territory.", label: "territoire" },
    ] as const;

    for (const { field, prefix, label } of scopes) {
      const own = get(context, `call.user.${field}`, null) as number | null;
      if (own == null) {
        if (role.startsWith(prefix)) throw new ForbiddenException(`Export impossible sans ${label} rattaché`);
        continue;
      }
      if (asIds(get(params, field, null)).some((id) => id !== own)) {
        throw new ForbiddenException(`Export limité à votre ${label}`);
      }
    }

    // Le périmètre d'un territoire est son territory_id, résolu côté serveur.
    const geo = get(params, "geo_selector", null);
    const ownTerritory = get(context, "call.user.territory_id", null);
    if (ownTerritory != null && geo != null) {
      throw new ForbiddenException("Export limité à votre territoire");
    }

    return next(params, context);
  }
}

const alias = "export.own_scope_guard";

export const ownScopeGuardMiddlewareBinding = [alias, OwnScopeGuardMiddleware];

export function ownScopeGuardMiddleware(): ConfiguredMiddleware<undefined> {
  return [alias, undefined];
}
