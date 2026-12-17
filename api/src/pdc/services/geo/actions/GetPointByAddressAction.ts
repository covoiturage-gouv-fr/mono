import { handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { GeoProviderInterfaceResolver } from "#/pdc/providers/geo/index.ts";
import { hasPermissionMiddleware } from "#/pdc/providers/middleware/index.ts";
import {
  handlerConfig,
  type ParamsInterface,
  type ResultInterface,
} from "@/pdc/services/geo/contracts/getPointByAddress.contract.ts";
import { alias } from "@/pdc/services/geo/contracts/getPointByAddress.schema.ts";

export class GetPointByAddressAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [hasPermissionMiddleware("common.geo.find"), [
      "validate",
      alias,
    ]],
    apiRoute: {
      path: "/geo/point/by_address",
      method: "GET",
      rateLimiter: {
        key: "rl-acquisition-check",
        limit: 2_000,
        windowMinute: 1,
      },
      rpcAnswerOnFailure: true,
    },
  });
  static readonly inject = [GeoProviderInterfaceResolver] as const;

  private provider: GeoProviderInterfaceResolver;
  constructor(provider: GeoProviderInterfaceResolver) {
    super();
    this.provider = provider;
  }

  public async handle(params: ParamsInterface): Promise<ResultInterface> {
    return this.provider.literalToPosition(
      `${params.litteral}, ${params.country}`,
    );
  }
}
