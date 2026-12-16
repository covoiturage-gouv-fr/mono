import {
  type ContextType,
  ForbiddenException,
  handler,
  InvalidParamsException,
  TooManyRequestsException,
} from "@/ilos/common/index.ts";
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
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/create.contract.ts";
import { aliasV3 } from "../contracts/create.schema.ts";
import { Export } from "../models/Export.ts";
import { ExportParams } from "../models/ExportParams.ts";
import { ExportRepositoryInterfaceResolver } from "../repositories/ExportRepository.ts";
import { TerritoryServiceInterfaceResolver } from "../services/TerritoryService.ts";
import { requireUserId } from "./ListAction.ts";
import { formatInTimeZone } from "dep:date-fns-tz";

const dayMs = 24 * 60 * 60 * 1000;

/**
 * `end_at` doit être strictement avant cette borne (UTC).
 *
 * Le worker tronque `end_at` à sa date UTC (borne exclusive) : le dernier jour exporté est la veille.
 * Il doit rester au plus J-5, J étant le jour civil dans le fuseau de la requête, d'où `end_at` < (J-3) à 00:00Z.
 * Calcul en UTC pur : le résultat ne dépend pas du fuseau de la machine.
 */
export function exportEndLimit(now: Date, tz: string): Date {
  let day: string;
  try {
    day = formatInTimeZone(now, tz, "yyyy-MM-dd");
  } catch {
    // La liste des fuseaux acceptés contient des alias (ex. "localtime") que date-fns-tz ne résout pas.
    throw new InvalidParamsException("Fuseau horaire non pris en charge");
  }
  const today = Date.parse(`${day}T00:00:00Z`);
  return new Date(today - maxEndDefault + 2 * dayMs);
}

export class CreateAction extends AbstractAction {
  static readonly ilos = handler({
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
      }),
    ],
    apiRoute: {
      path: "/exports",
      method: "POST",
      successHttpCode: 201,
    },
  });
  static readonly inject = [ExportRepositoryInterfaceResolver, TerritoryServiceInterfaceResolver] as const;

  protected exportRepository: ExportRepositoryInterfaceResolver;
  protected territoryService: TerritoryServiceInterfaceResolver;
  constructor(
    exportRepository: ExportRepositoryInterfaceResolver,
    territoryService: TerritoryServiceInterfaceResolver,
  ) {
    super();
    this.exportRepository = exportRepository;
    this.territoryService = territoryService;
  }

  protected override async handle(
    params: ParamsInterface,
    context: ContextType,
  ): Promise<ResultInterface> {
    const paramTarget = Export.target(context);

    const endLimit = exportEndLimit(new Date(), params.tz);
    if (new Date(params.end_at) >= endLimit) {
      throw new InvalidParamsException(`End should be before ${endLimit.toISOString().slice(0, 10)}`);
    }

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

    const geo_selector = await this.territoryService.resolve(geo);
    const hasPerimeter = Object.values(geo_selector ?? {}).some((codes) => codes?.length);
    if (ownTerritory && !hasPerimeter) {
      throw new ForbiddenException("Export limité à votre territoire");
    }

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
        geo_selector,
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
