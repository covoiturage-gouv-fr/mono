import { BrevoMailer } from "./BrevoMailer.ts";

export { BrevoMailer };
export { notification } from "./config.ts";
export { MailerInterfaceResolver, type MailMessage, type MailParams, type MailTemplate } from "./MailerInterface.ts";
export const defaultNotificationBindings = [BrevoMailer];
