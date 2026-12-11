import { ContextType, handler, TooManyRequestsException } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { DefaultTimezoneMiddleware } from "@/pdc/middlewares/DefaultTimezoneMiddleware.ts";
import {
  castToArrayMiddleware,
  copyFromContextMiddleware,
  hasPermissionMiddleware,
  validateDateMiddleware,
} from "@/pdc/providers/middleware/middlewares.ts";
import { ownScopeGuardMiddleware } from "@/pdc/services/export/middlewares/OwnScopeGuardMiddleware.ts";
import { maxActivePerUser, maxEndDefault, minStartDefault } from "../config/export.ts";
import { handlerConfig, ParamsInterface, ResultInterface } from "../contracts/create.contract.ts";
import { aliasV3 } from "../contracts/create.schema.ts";
import { Export } from "../models/Export.ts";
import { ExportParams } from "../models/ExportParams.ts";
import { ExportRepositoryInterfaceResolver } from "../repositories/ExportRepository.ts";
import { TerritoryServiceInterfaceResolver } from "../services/TerritoryService.ts";
import { requireUserId } from "./ListAction.ts";

const dayMs = 24 * 60 * 60 * 1000;

@handler({
  ...handlerConfig,
  middlewares: [
    hasPermissionMiddleware("common.export.create"),
    ["timezone", DefaultTimezoneMiddleware],
    // Avant les recopies de contexte, qui écrasent le périmètre demandé.
    ownScopeGuardMiddleware(),
    copyFromContextMiddleware(`call.user.operator_id`, "operator_id", false),
    copyFromContextMiddleware(
      `call.user.territory_id`,
      "territory_id",
      undefined,
    ),
    castToArrayMiddleware(["operator_id", "territory_id"]),
    ["validate", aliasV3],
    validateDateMiddleware({
      startPath: "start_at",
      endPath: "end_at",
      minStart: () => new Date(new Date().getTime() - minStartDefault),
      // Le worker tronque end_at à sa date (borne exclusive) : accepter end_at jusqu'à J-4 exporte au plus J-5.
      maxEnd: () => new Date(new Date().getTime() - maxEndDefault + dayMs),
    }),
  ],
  apiRoute: {
    path: "/exports",
    method: "POST",
    successHttpCode: 201,
  },
})
export class CreateAction extends AbstractAction {
  constructor(
    protected exportRepository: ExportRepositoryInterfaceResolver,
    protected territoryService: TerritoryServiceInterfaceResolver,
  ) {
    super();
  }

  protected override async handle(
    params: ParamsInterface,
    context: ContextType,
  ): Promise<ResultInterface> {
    const paramTarget = Export.target(context);

    // L'auteur vient toujours de la session, jamais du corps de la requête.
    const created_by = requireUserId(context);

    if (await this.exportRepository.countActive(created_by) >= maxActivePerUser) {
      throw new TooManyRequestsException(`At most ${maxActivePerUser} pending or running exports per user`);
    }

    // Un territoire de session fixe le périmètre : un geo_selector, même vide, élargirait l'export.
    const ownTerritory = context.call?.user?.territory_id != null;
    const geo = {
      start_at: params.start_at,
      end_at: params.end_at,
      territory_id: params.territory_id,
      geo_selector: ownTerritory ? undefined : params.geo_selector,
    };

    // Create the export request
    const {
      uuid,
      target,
      status,
      params: createParams,
    } = await this.exportRepository.create({
      created_by,
      target: paramTarget,
      params: new ExportParams({
        tz: params.tz,
        start_at: params.start_at,
        end_at: params.end_at,
        operator_id: params.operator_id,
        geo_selector: await this.territoryService.resolve(geo),
        display_selector: this.territoryService.displaySelector(geo),
      }),
    });

    return {
      uuid,
      target,
      status,
      start_at: new Date(createParams.get().start_at),
      end_at: new Date(createParams.get().end_at),
    };
  }
}
