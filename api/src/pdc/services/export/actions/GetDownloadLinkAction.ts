import { NotFoundException } from "@/ilos/common/exceptions/index.ts";
import { type ContextType, handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { hasPermissionMiddleware } from "../../../providers/middleware/middlewares.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/getDownloadLink.contract.ts";
import { alias } from "../contracts/getDownloadLink.schema.ts";
import { ExportStatus } from "../models/Export.ts";
import { ExportRepositoryInterfaceResolver } from "../repositories/ExportRepository.ts";
import { StorageService } from "../services/StorageService.ts";
import { requireUserId } from "./ListAction.ts";

export class GetDownloadLinkAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      hasPermissionMiddleware("common.export.list"),
      ["validate", alias],
    ],
    apiRoute: {
      path: "/exports/download-link/:id",
      method: "GET",
    },
  });
  static readonly inject = [StorageService, ExportRepositoryInterfaceResolver] as const;

  protected storage: StorageService;
  protected exportRepository: ExportRepositoryInterfaceResolver;
  constructor(
    storage: StorageService,
    exportRepository: ExportRepositoryInterfaceResolver,
  ) {
    super();
    this.storage = storage;
    this.exportRepository = exportRepository;
  }

  protected override async handle(
    params: ParamsInterface,
    context: ContextType,
  ): Promise<ResultInterface> {
    // Même garde que la liste : sans propriétaire, le dépôt ne filtrerait rien.
    const userId = requireUserId(context);

    const exportEntity = await this.exportRepository.get(params.id, userId);
    if (!exportEntity || exportEntity.status !== ExportStatus.SUCCESS || !exportEntity.filename) {
      throw new NotFoundException(`Export ${params.id} not found`);
    }
    const url = await this.storage.getOneTimeSignedUrl(exportEntity.filename);
    return { url };
  }
}
