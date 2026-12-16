import { ConfigInterfaceResolver, provider } from "@/ilos/common/index.ts";
import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import { exit } from "@/lib/process/index.ts";
import { type TemplateInterface, TemplateProviderInterfaceResolver } from "@/pdc/providers/template/index.ts";
import Handlebars from "dep:handlebars";
import mjml2html from "dep:mjml";
import mailer, { type SendMailOptions, type Transporter } from "dep:nodemailer";
import {
  type MailTemplateNotificationInterface,
  type NotificationTransporterInterface,
  NotificationTransporterInterfaceResolver,
  type StaticMailTemplateNotificationInterface,
} from "./interfaces/index.ts";

interface NotificationOptions {
  debug: boolean;
  debugToOverride: string;
  from: string;
}

const log = taggedLogger("[mail]");

export class NotificationMailTransporter
  implements NotificationTransporterInterface<MailTemplateNotificationInterface, Partial<SendMailOptions>> {
  static readonly ilos = provider({
    identifier: NotificationTransporterInterfaceResolver,
  });
  static readonly inject = [ConfigInterfaceResolver, TemplateProviderInterfaceResolver] as const;

  protected config: ConfigInterfaceResolver;
  protected templateProvider: TemplateProviderInterfaceResolver;
  transporter: Transporter | null = null;
  protected options: NotificationOptions = {} as NotificationOptions;

  constructor(
    config: ConfigInterfaceResolver,
    templateProvider: TemplateProviderInterfaceResolver,
  ) {
    this.config = config;
    this.templateProvider = templateProvider;
  }

  async init(): Promise<void> {
    this.setOptionsFromConfig();
    await this.createTransport(this.config.get("notification.mail.verifySmtp", false) as boolean);
  }

  async destroy(): Promise<void> {
    if (this.transporter) {
      this.transporter.close();
    }
  }

  protected setOptionsFromConfig(): void {
    try {
      const fromFullname = this.config.get("notification.mail.from.name");
      const fromEmail = this.config.get("notification.mail.from.email");
      const toFullname = this.config.get("notification.mail.to.name");
      const toEmail = this.config.get("notification.mail.to.email");
      const debug = this.config.get("notification.mail.debug", false) as boolean;

      this.options = {
        from: `${fromFullname} <${fromEmail}>`,
        debugToOverride: `${toFullname} <${toEmail}>`,
        debug,
      };
    } catch (e) {
      log.error("options failed", { error: errorCode(e) });
    }
  }

  protected async createTransport(verify = false): Promise<void> {
    if (!this.transporter) {
      const smtp = this.config.get("notification.mail.smtp");
      this.transporter = mailer.createTransport(smtp);
      if (verify) {
        try {
          await this.transporter.verify();
        } catch (e) {
          log.error("smtp connect failed", { error: e instanceof Error ? e.message : String(e) });
          exit(1);
        }
      }
    }
  }

  protected async render(template: TemplateInterface, mjml = false): Promise<string> {
    const result = this.templateProvider.render(template);
    return !mjml ? result : (await mjml2html(result)).html;
  }

  protected moustache(str: string, data: Record<string, unknown>, escape = (s: string) => s): string {
    return str.replace(/\{\{([^}]+)\}\}/g, (_, key) => escape(String(data[key.trim()] ?? "")));
  }

  async send(mail: MailTemplateNotificationInterface, options = {}): Promise<void> {
    if (!this.transporter) {
      throw new Error("NotificationMailTransporter: transporter not initialized — mail not configured");
    }
    const mailCtor = mail.constructor as StaticMailTemplateNotificationInterface;

    if ("message_html" in mail.data && typeof mail.data.message_html === "string") {
      mail.data.message_html = this.moustache(mail.data.message_html, mail.data, Handlebars.escapeExpression);
    }
    if ("message_text" in mail.data && typeof mail.data.message_text === "string") {
      mail.data.message_text = this.moustache(mail.data.message_text, mail.data);
    }

    await this.transporter.sendMail({
      ...options,
      from: this.options.from,
      to: this.options.debug ? this.options.debugToOverride : mail.to,
      subject: mailCtor.subject,
      html: mailCtor.templateMJML ? await this.render(new mailCtor.templateMJML(mail.data), true) : undefined,
      text: await this.render(new mailCtor.templateText(mail.data)),
    });
  }
}
