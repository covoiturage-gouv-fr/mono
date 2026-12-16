import { ConfigInterfaceResolver, provider } from "@/ilos/common/index.ts";
import {
  type MailTemplateNotificationInterface,
  NotificationTransporterInterfaceResolver,
} from "@/pdc/providers/notification/index.ts";
import { WelcomeUserNotification } from "../notifications/WelcomeUserNotification.ts";
import {
  type BrevoProviderInterface,
  BrevoProviderInterfaceResolver,
  type SendWelcomeEmailParams,
} from "../interfaces/BrevoProviderInterface.ts";

export class BrevoProvider implements BrevoProviderInterface {
  static readonly ilos = provider({
    identifier: BrevoProviderInterfaceResolver,
  });
  static readonly inject = [ConfigInterfaceResolver, NotificationTransporterInterfaceResolver] as const;

  private config: ConfigInterfaceResolver;
  private emailer: NotificationTransporterInterfaceResolver<MailTemplateNotificationInterface>;
  private apiUrl: string = "";
  private apiKey: string = "";
  private welcomeTemplateId: number = 0;

  constructor(
    config: ConfigInterfaceResolver,
    emailer: NotificationTransporterInterfaceResolver<MailTemplateNotificationInterface>,
  ) {
    this.config = config;
    this.emailer = emailer;
  }

  async init(): Promise<void> {
    this.apiUrl = this.config.get("brevo.apiUrl", "");
    this.apiKey = this.config.get("brevo.apiKey", "");
    this.welcomeTemplateId = this.config.get("brevo.welcomeTemplateId", 0);
  }

  async sendWelcomeEmail(params: SendWelcomeEmailParams): Promise<void> {
    if (!this.apiUrl || !this.apiKey || !this.welcomeTemplateId) {
      // Sans Brevo (local, CI) : même contenu via SMTP, visible dans Mailpit.
      await this.emailer.send(
        new WelcomeUserNotification(params.email, {
          email: params.email,
          siret: params.siret,
          action_href: params.login_url,
        }),
      );
      return;
    }

    const payload = {
      to: [{ email: params.email }],
      templateId: this.welcomeTemplateId,
      params: {
        email: params.email,
        siret: params.siret,
        login_url: params.login_url,
      },
    };

    const response = await fetch(this.apiUrl, {
      method: "POST",
      headers: {
        "accept": "application/json",
        "api-key": this.apiKey,
        "content-type": "application/json",
      },
      body: JSON.stringify(payload),
    });

    if (!response.ok) {
      const errorBody = await response.text();
      throw new Error(`Brevo API error: ${response.status} ${errorBody}`);
    }
  }
}
