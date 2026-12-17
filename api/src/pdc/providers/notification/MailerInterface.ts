export type MailTemplate = "welcome" | "purgeWarning" | "exportSuccess" | "exportError" | "exportSupport";

export type MailParams = Record<string, string | number>;

export interface MailMessage {
  template: MailTemplate;
  to: { email: string; name?: string };
  params: MailParams;
}

export abstract class MailerInterfaceResolver {
  /** Vrai si le template part réellement chez Brevo (clé API et ID de template présents). */
  abstract canSend(template: MailTemplate): boolean;
  abstract send(message: MailMessage): Promise<void>;
}
