import { type ContextType, ForbiddenException, handler } from "../../../../ilos/common/index.ts";
import { Action as AbstractAction } from "../../../../ilos/core/index.ts";
import { hasPermissionMiddleware } from "../../../providers/middleware/middlewares.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/list.contract.ts";
import { alias } from "../contracts/list.schema.ts";
import { ExportRepositoryInterfaceResolver } from "../repositories/ExportRepository.ts";
import { TerritoryServiceInterfaceResolver } from "../services/TerritoryService.ts";

/**
 * Propriétaire obligatoire : le filtre `created_by` du dépôt est conditionnel, un identifiant
 * absent renverrait donc **tous** les exports. Or un jeton Bearer (credentials opérateur) porte
 * un rôle et un opérateur, mais aucun identifiant utilisateur : on refuse au lieu de tout exposer.
 */
export function requireUserId(context: ContextType): number {
  const userId = context.call?.user?._id;
  if (typeof userId !== "number") {
    throw new ForbiddenException("Export listing requires a user session");
  }
  return userId;
}

export class listAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      hasPermissionMiddleware("common.export.list"),
      ["validate", alias],
    ],
    apiRoute: {
      path: "/exports/list",
      method: "POST",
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
    const userId = requireUserId(context);

    const exports = await this.exportRepository.list({
      created_by: userId,
      days: params.days,
    });

    // un même périmètre revient sur la plupart des exports d'un utilisateur : une résolution par périmètre
    const names = new Map<string, Promise<string[]>>();
    const territoryNames = (selector: Parameters<typeof this.territoryService.getTerritoryNames>[0]) => {
      const key = JSON.stringify(selector ?? null);
      if (!names.has(key)) names.set(key, this.territoryService.getTerritoryNames(selector));
      return names.get(key)!;
    };

    const data = await Promise.all(
      exports.map(async (exp) => ({
        uuid: exp.uuid,
        start_date: exp.params.get().start_at,
        end_date: exp.params.get().end_at,
        geo_selector: await territoryNames(exp.params.get().display_selector ?? exp.params.get().geo_selector),
        filename: exp.filename,
        file_size: exp.file_size,
        status: exp.status,
      })),
    );

    return {
      meta: null,
      data,
    };
  }
}
