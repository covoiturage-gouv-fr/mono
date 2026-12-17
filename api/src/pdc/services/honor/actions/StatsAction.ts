import { handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { hasPermissionMiddleware } from "#/pdc/providers/middleware/index.ts";

import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/stats.contract.ts";
import { alias } from "../contracts/stats.schema.ts";
import { HonorRepositoryInterfaceResolver } from "../providers/HonorRepositoryProvider.ts";

export class StatsAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      ["validate", alias],
      hasPermissionMiddleware("common.honor.stats"),
    ],
  });
  static readonly inject = [HonorRepositoryInterfaceResolver] as const;

  private pg: HonorRepositoryInterfaceResolver;
  constructor(pg: HonorRepositoryInterfaceResolver) {
    super();
    this.pg = pg;
  }

  public override async handle(params: ParamsInterface): Promise<ResultInterface> {
    return this.pg.stats(params);
  }
}
