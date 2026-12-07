/**
 * RPC API Version Configuration
 * @see https://tech.covoiturage.beta.gouv.fr/changes for a CHANGELOG
 * @documentation https://tech.covoiturage.beta.gouv.fr/
 */
import { env_or_default } from "@/lib/env/index.ts";

export const stableVersions = ["3.3.0", "3.4.0"];

export function parseVersions(raw: string): string[] {
  return raw.split(",").map((v) => v.trim()).filter(Boolean);
}

// APP_API_VERSIONS ouvre des versions en recette (ex. 3.5.0 en démo) ; absente, seules les stables sont servies.
export const versions = parseVersions(env_or_default("APP_API_VERSIONS", stableVersions.join(",")));

export function lastApiVersion(): string {
  return stableVersions[stableVersions.length - 1];
}
