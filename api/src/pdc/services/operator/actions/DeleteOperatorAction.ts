import { type ContextType, handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { hasPermissionMiddleware } from "#/pdc/providers/middleware/index.ts";
import { credentialsActor } from "#/pdc/services/auth/helpers/credentialsAudit.ts";
import { DexClient } from "#/pdc/services/auth/providers/DexClient.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/delete.contract.ts";
import { alias } from "../contracts/delete.schema.ts";
import { OperatorRepositoryProviderInterfaceResolver } from "../interfaces/OperatorRepositoryProviderInterface.ts";

const log = taggedLogger("[operator]");

export class DeleteOperatorAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [hasPermissionMiddleware("registry.operator.delete"), [
      "validate",
      alias,
    ]],
  });
  static readonly inject = [OperatorRepositoryProviderInterfaceResolver, DexClient] as const;

  private operatorRepository: OperatorRepositoryProviderInterfaceResolver;
  private dexClient: DexClient;
  constructor(operatorRepository: OperatorRepositoryProviderInterfaceResolver, dexClient: DexClient) {
    super();
    this.operatorRepository = operatorRepository;
    this.dexClient = dexClient;
  }

  public override async handle(params: ParamsInterface, context: ContextType): Promise<ResultInterface> {
    // Soft delete keeps the row: the operator's API keys must go explicitly
    try {
      await this.dexClient.deleteAllByOperator(params._id, {
        actor: credentialsActor(context),
        reason: "operator_deleted",
      });
    } catch (e) {
      log.error("operator kept, keys not deleted", { operator_id: params._id, error: errorCode(e) });
      throw e;
    }
    await this.operatorRepository.delete(params._id);
    log.info("operator deleted", { operator_id: params._id });
    return true;
  }
}
