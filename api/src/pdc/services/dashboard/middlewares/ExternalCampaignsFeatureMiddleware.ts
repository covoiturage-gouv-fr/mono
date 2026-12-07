import {
  ContextType,
  middleware,
  MiddlewareInterface,
  NotFoundException,
  ParamsType,
  ResultType,
} from "@/ilos/common/index.ts";
import { env_or_false } from "@/lib/env/index.ts";
import { ConfiguredMiddleware } from "@/pdc/providers/middleware/interfaces.ts";
import { NextFunction } from "dep:express";
import { parse, satisfies, tryParseRange } from "dep:semver";

// Lu à chaque appel : éteint tant que APP_FEATURE_EXTERNAL_CAMPAIGNS n'est pas "true".
export const externalCampaignsEnabled = (): boolean => env_or_false("APP_FEATURE_EXTERNAL_CAMPAIGNS");

// Une plage large (/v3) couvre aussi 3.4 : seule une plage limitée à 3.5 compte.
export const isV3_5Only = (apiVersionRange?: string): boolean => {
  const range = tryParseRange(apiVersionRange ?? "");
  return !!range && satisfies(parse("3.5.0"), range) && !satisfies(parse("3.4.0"), range);
};

// 404 plutôt que 403 : la fonctionnalité n'existe pas tant qu'elle est éteinte, quel que soit le rôle.
// La clé d'API opérateur n'y accède qu'en v3.5 (servie selon APP_API_VERSIONS) ; l'espace partenaires reste en /v3.
@middleware()
export class ExternalCampaignsFeatureMiddleware implements MiddlewareInterface {
  async process(params: ParamsType, context: ContextType, next: NextFunction): Promise<ResultType> {
    if (!externalCampaignsEnabled()) throw new NotFoundException("Fonctionnalité indisponible");
    if (context.call?.user?.role === "operator.application" && !isV3_5Only(context.call?.api_version_range)) {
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
