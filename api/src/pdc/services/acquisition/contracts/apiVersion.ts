import { isAtLeast } from "@/lib/semver/isAtLeast.ts";

// La v3.6 hérite des trajets de la v3.5 ; une plage large (/v3) reste sur le comportement historique.
export const isAtLeastV3_5 = (apiVersionRange?: string): boolean => isAtLeast(apiVersionRange, "3.5.0");
