import {
  type ContextType,
  ForbiddenException,
  middleware,
  type MiddlewareInterface,
  type ParamsType,
  type ResultType,
} from "#/ilos/common/index.ts";
import { get } from "#/lib/object/index.ts";
import type { NextFunction } from "#/ilos/common/index.ts";
import type { ConfiguredMiddleware } from "#/pdc/providers/middleware/interfaces.ts";

// Permission de manipulation des champs privilégiés, détenue par registry.admin seul.
export const MANAGE_SCOPES_PERMISSION = "registry.user.manageScopes";

// Rang hiérarchique : plus grand = plus de privilèges (registry.admin au sommet, inconnu = 0 fail-closed).
const ROLE_RANK: Record<string, number> = {
  "operator.user": 1,
  "territory.user": 1,
  "registry.user": 3,
  "operator.admin": 2,
  "territory.admin": 2,
  "registry.admin": 4,
};

export function roleRank(role: string): number {
  return ROLE_RANK[role] ?? 0;
}

// Famille du rôle : `registry`, `territory` ou `operator`.
export function roleFamily(role: string): string {
  return role.split(".")[0] ?? "";
}

// Un appelant gère un compte de sa famille et de rang inférieur ou égal au sien.
export function canManageRole(callerRole: string, targetRole: string): boolean {
  return roleFamily(targetRole) === roleFamily(callerRole) && roleRank(targetRole) <= roleRank(callerRole);
}

/**
 * Détecte l'octroi d'un périmètre (tableau `scopes` non vide).
 *
 * On ne tente pas de tolérer « seulement son propre territoire » : `territory_id` vient
 * du corps de la requête, donc de l'appelant, et `seedScopes` remplace tout le pivot —
 * un appelant pourrait ainsi évincer un compte multi-territoire de ses autres périmètres.
 * Sans la permission, aucun `scopes[]` n'est accepté ; le formulaire n'en envoie pas.
 */
function grantsScope(params: ParamsType): boolean {
  const scopes: unknown = get(params, "scopes", undefined);
  return Array.isArray(scopes) && scopes.length > 0;
}

/**
 * Garde les actions create/update user :
 * - champs privilégiés (login_siret, octroi de périmètre) réservés à MANAGE_SCOPES_PERMISSION ;
 * - interdit d'attribuer un rôle de rang supérieur à celui du caller (anti-escalade).
 */
export class UserScopeGuardMiddleware implements MiddlewareInterface {
  static readonly ilos = middleware();

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
  ): Promise<ResultType> {
    const permissions = (get(context, "call.user.permissions", []) || []) as string[];
    const callerRole = get(context, "call.user.role", "") as string;
    const hasManageScopes = permissions.includes(MANAGE_SCOPES_PERMISSION);

    // Gate champ privilégié : login_siret / octroi de périmètre sans la permission.
    const asksPrivileged = get(params, "login_siret", null) != null || grantsScope(params);
    if (asksPrivileged && !hasManageScopes) {
      throw new ForbiddenException("login_siret / octroi de scope réservé à registry.admin");
    }

    // Garde hiérarchie : ne pas attribuer un rôle plus privilégié que soi.
    const targetRole = get(params, "role", "") as string;
    if (targetRole && roleRank(targetRole) > roleRank(callerRole)) {
      throw new ForbiddenException("Attribution d'un rôle de rang supérieur interdite");
    }

    // Seul registry.admin change de famille.
    if (targetRole && !hasManageScopes && roleFamily(targetRole) !== roleFamily(callerRole)) {
      throw new ForbiddenException("Attribution d'un rôle d'une autre famille interdite");
    }

    return next(params, context);
  }
}

const alias = "dashboard.user_scope_guard";

export const userScopeGuardMiddlewareBinding = [alias, UserScopeGuardMiddleware];

export function userScopeGuardMiddleware(): ConfiguredMiddleware<undefined> {
  return [alias, undefined];
}
