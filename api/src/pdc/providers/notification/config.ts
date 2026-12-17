import { env_or_fail, env_or_int } from "#/lib/env/index.ts";

// BREVO_WELCOME_TEMPLATE_ID : ancien nom, lu en repli.
const templateId = (key: string, fallback = 0) => env_or_int(key, fallback);

export const notification = {
  brevo: {
    apiUrl: env_or_fail("BREVO_API_URL", "https://api.brevo.com/v3/smtp/email"),
    apiKey: env_or_fail("BREVO_API_KEY", ""),
    templates: {
      welcome: templateId("BREVO_TEMPLATE_WELCOME", templateId("BREVO_WELCOME_TEMPLATE_ID")),
      purgeWarning: templateId("BREVO_TEMPLATE_PURGE_WARNING"),
      exportSuccess: templateId("BREVO_TEMPLATE_EXPORT_SUCCESS"),
      exportError: templateId("BREVO_TEMPLATE_EXPORT_ERROR"),
      exportSupport: templateId("BREVO_TEMPLATE_EXPORT_SUPPORT"),
    },
  },
};
