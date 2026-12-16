import { type ContextType, handler, NotFoundException } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { CarpoolStatusService } from "#/pdc/providers/carpool/providers/CarpoolStatusService.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/status.contract.ts";
import { alias, v3_5alias } from "../contracts/status.schema.ts";

export class StatusJourneyAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      ["validate.versioned", { default: alias, v3_5: v3_5alias }],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        operator: "operator.acquisition.status",
      }),
    ],
    apiRoute: {
      path: "/journeys/:operator_journey_id",
      method: "GET",
      rateLimiter: {
        key: "rl-acquisition-check",
        limit: 2_000,
        windowMinute: 1,
      },
      rpcAnswerOnSuccess: false,
      rpcAnswerOnFailure: true,
    },
  });
  static readonly inject = [CarpoolStatusService] as const;

  private statusService: CarpoolStatusService;
  constructor(
    statusService: CarpoolStatusService,
  ) {
    super();
    this.statusService = statusService;
  }

  protected override async handle(params: ParamsInterface, context: ContextType): Promise<ResultInterface> {
    const { operator_journey_id, operator_id } = params;
    const result = await this.statusService.findByOperatorJourneyId(
      operator_id,
      operator_journey_id,
      context.call?.api_version_range || "3.1",
    );

    if (!result) {
      throw new NotFoundException();
    }

    return this.statusService.castToStatusResult(operator_journey_id, result);
  }
}
