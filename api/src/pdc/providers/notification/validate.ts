import { isHardenedEnv, isShadowEnv } from "#/lib/env/hardened.ts";

const TEMPLATE_VARS = {
  welcome: "BREVO_TEMPLATE_WELCOME",
  purgeWarning: "BREVO_TEMPLATE_PURGE_WARNING",
  exportSuccess: "BREVO_TEMPLATE_EXPORT_SUCCESS",
  exportError: "BREVO_TEMPLATE_EXPORT_ERROR",
  exportSupport: "BREVO_TEMPLATE_EXPORT_SUPPORT",
} as const;

// Prod et démo : Brevo obligatoire. Shadow : durci mais sans aucune sortie, e-mail coupé.
export function requiresBrevo(env: Record<string, string | undefined>): boolean {
  return isHardenedEnv(env) && !isShadowEnv(env);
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
