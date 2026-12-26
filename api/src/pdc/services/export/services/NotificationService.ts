import { support } from "#/config/contacts.ts";
import { provider } from "#/ilos/common/meta.ts";
import { ConfigInterfaceResolver, type ContextType, KernelInterfaceResolver } from "#/ilos/common/index.ts";
import { MailerInterfaceResolver } from "#/pdc/providers/notification/index.ts";
import { Export } from "#/pdc/services/export/models/Export.ts";
import { UserRepositoryInterfaceResolver } from "#/pdc/services/export/repositories/UserRepository.ts";

export function exportsUrl(appUrl: string): string {
  return new URL("/activite/export/", appUrl).toString();
}

export type NotificationProvider = {
  success(exp: Export): Promise<void>;
  error(exp: Export): Promise<void>;
  support(exp: Export): Promise<void>;
};

export abstract class NotificationProviderResolver implements NotificationProvider {
  public async success(_exp: Export): Promise<void> {
    throw new Error("Not implemented");
  }
  public async error(_exp: Export): Promise<void> {
    throw new Error("Not implemented");
  }
  public async support(_exp: Export): Promise<void> {
    throw new Error("Not implemented");
  }
}

export class NotificationService {
  static readonly ilos = provider({
    identifier: NotificationProviderResolver,
  });
  static readonly inject = [
    KernelInterfaceResolver,
    UserRepositoryInterfaceResolver,
    MailerInterfaceResolver,
    ConfigInterfaceResolver,
  ] as const;

  protected kernel: KernelInterfaceResolver;
  protected userRepository: UserRepositoryInterfaceResolver;
  protected mailer: MailerInterfaceResolver;
  protected config: ConfigInterfaceResolver;
  protected defaultContext: ContextType = {
    channel: { service: "export" },
    call: { user: {} },
  };

  public constructor(
    kernel: KernelInterfaceResolver,
    userRepository: UserRepositoryInterfaceResolver,
    mailer: MailerInterfaceResolver,
    config: ConfigInterfaceResolver,
  ) {
    this.kernel = kernel;
    this.userRepository = userRepository;
    this.mailer = mailer;
    this.config = config;
  }

  /**
   * Tell the export creator their export is ready (listed on the partner space)
   */
  public async success(exp: Export): Promise<void> {
    const creator = await this.creator(exp);
    if (!creator) return;
    const { email, fullname } = creator;
    await this.mailer.send({
      template: "exportSuccess",
      to: { email, name: fullname },
      params: { fullname, exports_url: exportsUrl(this.config.get("app_url")) },
    });
  }

  /**
   * Send an error message to the export creator
   */
  public async error(exp: Export): Promise<void> {
    const creator = await this.creator(exp);
    if (!creator) return;
    const { email, fullname } = creator;
    await this.mailer.send({
      template: "exportError",
      to: { email, name: fullname },
      params: { fullname, support_email: support.email },
    });
  }

  /**
   * Notify the technical support about an error
   */
  public async support(exp: Export): Promise<void> {
    const { email, fullname } = support;
    await this.mailer.send({
      template: "exportSupport",
      to: { email, name: fullname },
      params: {
        export_id: exp._id,
        uuid: exp.uuid,
        target: exp.target,
        status: exp.status,
        error: String(exp.error ?? ""),
      },
    });
  }

  // null : compte sans adresse (données personnelles effacées), personne à notifier.
  protected async creator(exp: Export): Promise<{ email: string; fullname: string } | null> {
    const user = await this.userRepository.find(exp.created_by);
    if (!user) {
      throw new Error(`Export creator ${exp.created_by} not found`);
    }
    return user.email ? { email: user.email, fullname: user.fullname } : null;
  }
}
