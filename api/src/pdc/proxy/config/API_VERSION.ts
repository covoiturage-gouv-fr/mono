/**
 * RPC API Version Configuration
 * @see https://tech.covoiturage.beta.gouv.fr/changes for a CHANGELOG
 * @documentation https://tech.covoiturage.beta.gouv.fr/
 */
import { env_or_default } from "@/lib/env/index.ts";

export const stableVersions = ["3.3.0", "3.4.0"];

export function parseVersions(raw: string): string[] {
  const list = raw.split(",").map((v) => v.trim()).filter(Boolean);
  if (!list.length) throw new Error("APP_API_VERSIONS est vide : aucune version servie");
  return list;
}

// APP_API_VERSIONS ouvre des versions en recette (ex. 3.5.0 et 3.6.0 en démo) ; absente, seules les stables sont servies.
export const versions = parseVersions(env_or_default("APP_API_VERSIONS", stableVersions.join(",")));

export function lastApiVersion(): string {
  return stableVersions[stableVersions.length - 1];
}
