import { type ContextType, handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";

import { CarpoolAcquisitionService } from "#/pdc/providers/carpool/index.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/cancel.contract.ts";
import { alias, v3_5alias } from "../contracts/cancel.schema.ts";

export class CancelJourneyAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      ["validate.versioned", { default: alias, v3_5: v3_5alias }],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        operator: "operator.acquisition.cancel",
      }),
    ],
    apiRoute: {
      path: "/journeys/:operator_journey_id/cancel",
      method: "POST",
      rateLimiter: {
        key: "rl-acquisition",
        limit: 10_000,
        windowMinute: 1,
      },
      rpcAnswerOnSuccess: true,
      rpcAnswerOnFailure: true,
    },
  });
  static readonly inject = [CarpoolAcquisitionService] as const;

  private acquisitionService: CarpoolAcquisitionService;
  constructor(
    acquisitionService: CarpoolAcquisitionService,
  ) {
    super();
    this.acquisitionService = acquisitionService;
  }

  protected override async handle(params: ParamsInterface, context: ContextType): Promise<ResultInterface> {
    const { operator_id, operator_journey_id } = params;
    await this.acquisitionService.cancelRequest({
      api_version: context.call?.api_version_range || "3",
      operator_id,
      operator_journey_id,
      cancel_code: params.code,
      cancel_message: params.message,
    });
  }
}
