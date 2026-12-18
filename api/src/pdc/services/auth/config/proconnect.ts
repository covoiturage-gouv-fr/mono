import { apiUrl } from "#/config/proxy.ts";
import { callbackUrl } from "#/config/urls.ts";
import { env, env_or_true } from "#/lib/env/index.ts";
import { env_or_fail_unless_shadow, isShadowEnv } from "#/lib/env/hardened.ts";

const baseUrl = env_or_fail_unless_shadow("PROCONNECT_BASE_URL");

// Absente en shadow : désactivé ; vide ailleurs : new URL échoue au chargement, comme avant.
const unconfigured = isShadowEnv() && baseUrl === "";

export const enabled = env_or_true("PROCONNECT_ENABLED") && !unconfigured;
export const require_mfa = env_or_true("PROCONNECT_REQUIRE_MFA");
export const client_id = env_or_fail_unless_shadow("PROCONNECT_CLIENT_ID");
export const client_secret = env_or_fail_unless_shadow("PROCONNECT_CLIENT_SECRET");
export const base_url = unconfigured ? undefined : new URL(baseUrl);

// Déduits de `APP_API_URL`, dont `AuthRouter` reconstruit l'URL de rappel : les deux doivent
// s'accorder, sinon le fournisseur refuse l'échange du code. Variables gardées en échappatoire.
export const redirect_url = env("PROCONNECT_REDIRECT_URL") || callbackUrl(apiUrl, "/auth/login/callback");
export const logout_redirect_url = env("PROCONNECT_LOGOUT_REDIRECT_URL") ||
  callbackUrl(apiUrl, "/auth/logout/callback");
