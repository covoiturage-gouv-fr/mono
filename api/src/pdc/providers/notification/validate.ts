const HARDENED_ENVS = ["production", "demo"];

const TEMPLATE_VARS = {
  welcome: "BREVO_TEMPLATE_WELCOME",
  purgeWarning: "BREVO_TEMPLATE_PURGE_WARNING",
  exportSuccess: "BREVO_TEMPLATE_EXPORT_SUCCESS",
  exportError: "BREVO_TEMPLATE_EXPORT_ERROR",
  exportSupport: "BREVO_TEMPLATE_EXPORT_SUPPORT",
} as const;

// NODE_ENV et APP_ENV sont tous deux contrôlés : un désaccord ne doit pas désactiver la vérification.
export function isHardenedEnv(env: Record<string, string | undefined>): boolean {
  return [env.NODE_ENV, env.APP_ENV].some((e) => e !== undefined && HARDENED_ENVS.includes(e));
}

/** Noms (jamais les valeurs) des variables Brevo manquantes. */
export function missingBrevoVars(
  brevo: { apiKey?: string; templates?: Partial<Record<keyof typeof TEMPLATE_VARS, number>> },
): string[] {
  const missing: string[] = [];
  if (!brevo.apiKey) missing.push("BREVO_API_KEY");
  for (const [key, name] of Object.entries(TEMPLATE_VARS)) {
    if (!brevo.templates?.[key as keyof typeof TEMPLATE_VARS]) missing.push(name);
  }
  return missing;
}
