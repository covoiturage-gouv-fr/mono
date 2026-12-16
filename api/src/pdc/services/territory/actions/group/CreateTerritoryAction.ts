import { handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { hasPermissionMiddleware } from "@/pdc/providers/middleware/index.ts";

import {
  handlerConfig,
  type ParamsInterface,
  type ResultInterface,
} from "@/pdc/services/territory/contracts/create.contract.ts";
import { alias } from "@/pdc/services/territory/contracts/create.schema.ts";
import { TerritoryRepositoryProviderInterfaceResolver } from "../../interfaces/TerritoryRepositoryProviderInterface.ts";

export class CreateTerritoryAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [hasPermissionMiddleware("registry.territory.create"), [
      "validate",
      alias,
    ]],
    apiRoute: {
      path: "/dashboard/territory",
      action: "dashboard:createTerritory",
      method: "POST",
    },
  });
  static readonly inject = [TerritoryRepositoryProviderInterfaceResolver] as const;

  private territoryRepository: TerritoryRepositoryProviderInterfaceResolver;
  constructor(
    territoryRepository: TerritoryRepositoryProviderInterfaceResolver,
  ) {
    super();
    this.territoryRepository = territoryRepository;
  }

  public override async handle(params: ParamsInterface): Promise<ResultInterface> {
    return this.territoryRepository.create(params);
  }
}
