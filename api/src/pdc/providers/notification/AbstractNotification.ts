import type { StaticTemplateInterface } from "#/pdc/providers/template/index.ts";
import type { MailRecipient, MailTemplateNotificationInterface } from "./interfaces/index.ts";

export abstract class AbstractMailNotification<Data = unknown> implements MailTemplateNotificationInterface<Data> {
  static readonly templateText: StaticTemplateInterface;
  static readonly templateMJML: StaticTemplateInterface;
  static readonly subject: string;

  public readonly to: MailRecipient;
  public readonly data: Partial<Data>;
  constructor(
    to: MailRecipient,
    data: Partial<Data>,
  ) {
    this.to = to;
    this.data = data;
  }
}
