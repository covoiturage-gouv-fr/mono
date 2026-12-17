import { handler, KernelInterfaceResolver, NotFoundException } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { hasPermissionMiddleware } from "#/pdc/providers/middleware/index.ts";

import { CompanyRepositoryProviderInterfaceResolver } from "../interfaces/CompanyRepositoryProviderInterface.ts";

import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { maskSiren } from "#/pdc/services/auth/providers/proconnectLog.ts";
const log = taggedLogger("[company]");

import { signature as fetchSignature } from "../contracts/fetch.contract.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/find.contract.ts";
import { alias } from "../contracts/find.schema.ts";

export class FindAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [hasPermissionMiddleware("common.company.find"), [
      "validate",
      alias,
    ]],
  });
  static readonly inject = [CompanyRepositoryProviderInterfaceResolver, KernelInterfaceResolver] as const;

  private repository: CompanyRepositoryProviderInterfaceResolver;
  private kernel: KernelInterfaceResolver;
  constructor(
    repository: CompanyRepositoryProviderInterfaceResolver,
    kernel: KernelInterfaceResolver,
  ) {
    super();
    this.repository = repository;
    this.kernel = kernel;
  }

  public async handle(params: ParamsInterface): Promise<ResultInterface | null> {
    const {
      query: { siret, _id },
      forceRemoteUpdate,
    } = params;

    if (forceRemoteUpdate && siret) {
      await this.fetch(siret);
    }

    try {
      let res: ResultInterface;

      if (siret) {
        res = await this.repository.findBySiret(siret);
      } else {
        res = await this.repository.findById(_id as number);
      }

      if (res === null) {
        throw new NotFoundException(`Cant find this company, try force update`);
      }

      return res;
    } catch (e) {
      log.error("find failed", { error: errorCode(e), siren: maskSiren(siret) });
      return null;
    }
  }

  protected async fetch(siret: string): Promise<void> {
    await this.kernel.call(fetchSignature, siret, {
      call: {
        user: {
          permissions: ["registry.company.fetch"],
        },
      },
      channel: {
        service: handlerConfig.service,
      },
    });
  }
}
