import { handler, InvalidParamsException } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";

import { castUserStringToUTC, subDaysTz, today } from "#/pdc/helpers/dates.helper.ts";
import { decimalIntOrRaw } from "#/pdc/helpers/string.helper.ts";
import { castFromStatusEnum } from "#/pdc/providers/carpool/helpers/castStatus.ts";
import { CarpoolStatusService } from "#/pdc/providers/carpool/providers/CarpoolStatusService.ts";
import { isAfter, isBefore } from "date-fns";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/list.contract.ts";
import { alias, v3_5alias } from "../contracts/list.schema.ts";

const MAX_LIMIT = 1000;

// La v3.5 refuse limit > 100 à la validation ; les versions antérieures sont écrêtées à 1000 sans erreur.
export function listLimit(limit?: number): number {
  return Math.min(limit || 50, MAX_LIMIT);
}

export function listQuery(query: Record<string, unknown>): Record<string, unknown> {
  const q = { ...query };
  if ("offset" in q) q.offset = decimalIntOrRaw(q.offset);
  if ("limit" in q) q.limit = decimalIntOrRaw(q.limit);
  return q;
}

export class ListJourneyAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      ["validate.versioned", { default: alias, v3_5: v3_5alias }],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        operator: "operator.acquisition.status",
      }),
    ],
    apiRoute: {
      path: "/journeys",
      method: "GET",
      rateLimiter: {
        key: "rl-acquisition-check",
        limit: 2_000,
        windowMinute: 1,
      },
      rpcAnswerOnSuccess: false,
      rpcAnswerOnFailure: true,
      actionParamsFn: (req) => listQuery(req.query as Record<string, unknown>),
    },
  });
  static readonly inject = [CarpoolStatusService] as const;

  private status: CarpoolStatusService;
  constructor(status: CarpoolStatusService) {
    super();
    this.status = status;
  }

  protected async handle(params: ParamsInterface): Promise<ResultInterface> {
    const acquisitions = await this.status.findBy(
      this.applyDefault(params),
    );
    return acquisitions;
  }

  protected applyDefault(params: ParamsInterface) {
    const { operator_id, start, end, status, offset, limit } = params;
    const todayDate = today();
    const endDate = castUserStringToUTC(end) || todayDate;
    const startDate = castUserStringToUTC(start) || subDaysTz(todayDate, 7);
    this.validateStartEnd(startDate, endDate, todayDate);

    return {
      operator_id,
      status: castFromStatusEnum(status),
      start: startDate,
      end: endDate,
      offset: offset || 0,
      limit: listLimit(limit),
    };
  }

  protected validateStartEnd(startDate: Date, endDate: Date, todayDate: Date) {
    if (isAfter(startDate, endDate)) {
      throw new InvalidParamsException("Start should be before end");
    }
    if (isAfter(endDate, todayDate)) {
      throw new InvalidParamsException("End should be before now");
    }
    const maxStartDate = subDaysTz(todayDate, 90);
    if (isBefore(startDate, maxStartDate)) {
      throw new InvalidParamsException(
        `Start should be after ${maxStartDate.toISOString()}`,
      );
    }
  }
}
