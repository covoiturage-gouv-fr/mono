import { NotFoundException } from "@/ilos/common/exceptions/index.ts";
import { handler } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import { hasPermissionMiddleware } from "../../../providers/middleware/middlewares.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/fail.contract.ts";
import { alias } from "../contracts/fail.schema.ts";
import { ExportStatus } from "../models/Export.ts";
import { ExportRepositoryInterfaceResolver } from "../repositories/ExportRepository.ts";
import { NotificationService } from "../services/NotificationService.ts";

const log = taggedLogger("[export]");

export class FailAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig,
    middlewares: [
      hasPermissionMiddleware("datalake.export.process"),
      ["validate", alias],
    ],
    apiRoute: { path: "/exports/:uuid/fail", method: "POST" },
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

    // idempotent no-op: already failed, do not re-notify
    if (exp.status === ExportStatus.FAILURE) return { status: exp.status };
    // only a running export may fail — never downgrade a completed one
    if (exp.status !== ExportStatus.RUNNING) return { status: exp.status };

    // sets status = failure, stores the error JSON and logs the failure event
    await this.exportRepository.error(exp._id, params.message);

    // notifications best-effort: the row is already 'failure', a missing creator
    // (or mail outage) must not undo it — mirror CompleteAction's non-fatal email
    try {
      await this.notification.error({ ...exp, error: params.message });
      await this.notification.support({ ...exp, error: params.message });
    } catch (e) {
      log.error("notification failed after failure", { uuid: exp.uuid, error: errorCode(e) });
    }

    return { status: ExportStatus.FAILURE };
  }
}
