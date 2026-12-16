import { type ContextType, handler, InvalidParamsException } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { get, omit } from "@/lib/object/index.ts";
import { CarpoolAcquisitionService } from "@/pdc/providers/carpool/index.ts";
import { OperatorClass, type PatchRequest, type Position } from "@/pdc/providers/carpool/interfaces/index.ts";
import { hasPermissionMiddleware } from "@/pdc/providers/middleware/index.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/patch.contract.ts";
import { isAtLeastV3_5 } from "../contracts/apiVersion.ts";
import { alias, v3_5alias } from "../contracts/patch.schema.ts";
import { assertJourneyDates, assertJourneyNotExpired } from "../helpers/journeyDates.ts";

// Le chemin l'emporte sur le corps ; en v3.5 le doublon est refusé plutôt qu'ignoré.
export function patchParams(req: { params: Record<string, string>; query: unknown; body: Record<string, unknown> }) {
  const { api_version, ...rparams } = req.params;
  if (isAtLeastV3_5(api_version) && "operator_journey_id" in req.body) {
    throw new InvalidParamsException("operator_journey_id ne doit pas figurer dans le corps de la requête");
  }
  return { ...(req.query as object), ...req.body, ...rparams };
}

export class PatchJourneyAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      ["validate.versioned", { default: alias, v3_5: v3_5alias }],
      hasPermissionMiddleware("operator.acquisition.create"),
    ],
    apiRoute: {
      path: "/journeys/:operator_journey_id",
      method: "PATCH",
      rateLimiter: {
        key: "rl-acquisition-check",
        limit: 2_000,
        windowMinute: 1,
      },
      rpcAnswerOnSuccess: false,
      rpcAnswerOnFailure: true,
      actionParamsFn: patchParams,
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

  protected async handle(params: ParamsInterface, context: ContextType): Promise<ResultInterface> {
    this.validateDates(params, context);
    const request = this.convertPayloadToRequest(context, params);
    await this.acquisitionService.patchCarpool(request, {
      rejectCanceled: isAtLeastV3_5(context.call?.api_version_range),
    });
  }

  protected validateDates(params: ParamsInterface, context: ContextType): void {
    if (!isAtLeastV3_5(context.call?.api_version_range)) return;
    const now = new Date();
    const start = params.start.datetime;
    assertJourneyDates({ start, end: params.end.datetime, now });
    assertJourneyNotExpired({ start, now });
  }

  protected convertPayloadToRequest(context: ContextType, params: ParamsInterface): PatchRequest {
    return {
      ...omit(params, ["start", "end"]),
      ...this.wrapDatetime(params, "start"),
      ...this.wrapDatetime(params, "end"),
      ...this.wrapOperatorClass(params),
      ...this.wrapApiVersion(context),
      ...this.wrapOperatorId(context),
      ...this.wrapOperatorTripId(params),
    };
  }

  protected wrapDatetime(params: ParamsInterface, type: "start" | "end"): { [key: string]: Date | Position } {
    if (!params[type]) {
      throw new Error(`Missing '${type}' parameter`);
    }

    const { datetime, lat, lon } = params[type];

    return {
      [`${type}_datetime`]: datetime,
      [`${type}_position`]: { lat, lon },
    };
  }

  protected wrapApiVersion(context: ContextType): { api_version: string } {
    return { api_version: get(context, "call.api_version_range", "3") as string };
  }

  protected wrapOperatorId(context: ContextType): { operator_id: number } {
    const operator_id = get(context, "call.user.operator_id");
    if (!operator_id) {
      throw new Error("Missing 'operator_id' in context");
    }

    return { operator_id: operator_id as number };
  }

  protected wrapOperatorClass(params: ParamsInterface): { operator_class?: OperatorClass } {
    const operator_class = params.operator_class ? OperatorClass[params.operator_class] : undefined;
    if (operator_class === undefined) {
      throw new Error("Invalid 'operator_class' parameter");
    }

    return operator_class ? { operator_class } : {};
  }

  protected wrapOperatorTripId(params: ParamsInterface): { operator_trip_id?: string } {
    return params.operator_trip_id ? { operator_trip_id: params.operator_trip_id } : {};
  }
}
