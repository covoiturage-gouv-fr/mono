import {
  type ContextType,
  middleware,
  type MiddlewareInterface,
  NotFoundException,
  type ParamsType,
  type ResultType,
} from "#/ilos/common/index.ts";
import { env_or_false } from "#/lib/env/index.ts";
import { isAtLeast } from "#/lib/semver/isAtLeast.ts";
import type { ConfiguredMiddleware } from "#/pdc/providers/middleware/interfaces.ts";
import type { NextFunction } from "#/ilos/common/index.ts";

// Lu à chaque appel : éteint tant que APP_FEATURE_EXTERNAL_CAMPAIGNS n'est pas "true".
export const externalCampaignsEnabled = (): boolean => env_or_false("APP_FEATURE_EXTERNAL_CAMPAIGNS");

// 404 plutôt que 403 : la fonctionnalité n'existe pas tant qu'elle est éteinte, quel que soit le rôle.
// La clé d'API opérateur n'y accède qu'à partir de la v3.6 (servie selon APP_API_VERSIONS) ; l'espace partenaires reste en /v3.
export class ExternalCampaignsFeatureMiddleware implements MiddlewareInterface {
  static readonly ilos = middleware();

  async process(params: ParamsType, context: ContextType, next: NextFunction): Promise<ResultType> {
    if (!externalCampaignsEnabled()) throw new NotFoundException("Fonctionnalité indisponible");
    if (context.call?.user?.role === "operator.application" && !isAtLeast(context.call?.api_version_range, "3.6.0")) {
      throw new NotFoundException("Fonctionnalité indisponible");
    }
    return next(params, context);
  }
}

const alias = "dashboard.external_campaigns_feature";

export const externalCampaignsFeatureMiddlewareBinding = [alias, ExternalCampaignsFeatureMiddleware];

export function externalCampaignsFeatureMiddleware(): ConfiguredMiddleware<undefined> {
  return [alias, undefined];
}
