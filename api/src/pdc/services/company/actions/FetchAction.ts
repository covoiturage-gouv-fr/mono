import { handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { hasPermissionMiddleware } from "@/pdc/providers/middleware/index.ts";

import { CompanyDataSourceProviderInterfaceResolver } from "../interfaces/CompanyDataSourceProviderInterface.ts";
import { CompanyRepositoryProviderInterfaceResolver } from "../interfaces/CompanyRepositoryProviderInterface.ts";

import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/fetch.contract.ts";
import { alias } from "../contracts/fetch.schema.ts";

export class FetchAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [hasPermissionMiddleware("registry.company.fetch"), [
      "validate",
      alias,
    ]],
    apiRoute: {
      path: "/company/fetch",
      method: "POST",
    },
  });
  static readonly inject = [
    CompanyDataSourceProviderInterfaceResolver,
    CompanyRepositoryProviderInterfaceResolver,
  ] as const;

  private ds: CompanyDataSourceProviderInterfaceResolver;
  private repository: CompanyRepositoryProviderInterfaceResolver;
  constructor(
    ds: CompanyDataSourceProviderInterfaceResolver,
    repository: CompanyRepositoryProviderInterfaceResolver,
  ) {
    super();
    this.ds = ds;
    this.repository = repository;
  }

  public override async handle(params: ParamsInterface): Promise<ResultInterface> {
    const siret = typeof params === "string" ? params : params.siret;
    const data = await this.ds.find(siret);
    await this.repository.updateOrCreate(data);

    return this.repository.findBySiret(siret);
  }
}
