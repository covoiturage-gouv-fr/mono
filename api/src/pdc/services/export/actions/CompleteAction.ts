import { NotFoundException } from "#/ilos/common/exceptions/index.ts";
import { handler } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { hasPermissionMiddleware } from "../../../providers/middleware/middlewares.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/complete.contract.ts";
import { alias } from "../contracts/complete.schema.ts";
import { ExportStatus } from "../models/Export.ts";
import { ExportRepositoryInterfaceResolver } from "../repositories/ExportRepository.ts";
import { NotificationService } from "../services/NotificationService.ts";

const log = taggedLogger("[export]");

export class CompleteAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      hasPermissionMiddleware("datalake.export.process"),
      ["validate", alias],
    ],
    apiRoute: { path: "/exports/:uuid/complete", method: "POST" },
  });
  static readonly inject = [ExportRepositoryInterfaceResolver, NotificationService] as const;

  protected exportRepository: ExportRepositoryInterfaceResolver;
  protected notification: NotificationService;
  constructor(
    exportRepository: ExportRepositoryInterfaceResolver,
    notification: NotificationService,
  ) {
    super();
    this.exportRepository = exportRepository;
    this.notification = notification;
  }

  protected override async handle(params: ParamsInterface): Promise<ResultInterface> {
    const exp = await this.exportRepository.get(params.uuid);
    if (!exp) throw new NotFoundException(`Export ${params.uuid} not found`);

    // idempotent no-op: already succeeded, do not email a second time
    if (exp.status === ExportStatus.SUCCESS) return { status: exp.status };
    // only a running export may complete — never resurrect one the reaper failed
    if (exp.status !== ExportStatus.RUNNING) return { status: exp.status };

    const filename = `${exp.uuid}.csv.zip`;
    await this.exportRepository.update(exp._id, { filename, file_size: params.file_size });
    await this.exportRepository.status(exp._id, ExportStatus.SUCCESS);

    // notify the export creator it is ready — best-effort: the file exists and the
    // row is SUCCESS, so a missing creator must not block/undo completion
    try {
      await this.notification.success(exp);
    } catch (e) {
      log.error("notification failed after completion", { uuid: exp.uuid, error: errorCode(e) });
    }

    return { status: ExportStatus.SUCCESS };
  }
}
