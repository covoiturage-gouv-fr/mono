import type { StaticTemplateInterface } from "#/pdc/providers/template/index.ts";

export type MailRecipient = string | { name: string; address: string };

export interface MailTemplateNotificationInterface<Data = unknown> {
  readonly data: Partial<Data>;
  readonly to: MailRecipient;
}

// deno-lint-ignore no-explicit-any -- le paramètre du constructeur est contravariant : unknown rejetterait les classes de notification concrètes
export interface StaticMailTemplateNotificationInterface<Data = any> {
  readonly subject: string;
  readonly templateMJML?: StaticTemplateInterface<Data>;
  readonly templateText: StaticTemplateInterface<Data>;
  new (
    to: MailRecipient,
    data: Partial<Data>,
  ): MailTemplateNotificationInterface<Data>;
}
