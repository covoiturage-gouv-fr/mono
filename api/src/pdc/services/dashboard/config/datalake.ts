import { env_or_fail } from "@/lib/env/index.ts";

export const url = env_or_fail("DATALAKE_INTERNAL_URL", "");
export const key = env_or_fail("DATALAKE_INTERNAL_KEY", "");
