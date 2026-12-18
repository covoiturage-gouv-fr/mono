import process from "node:process";
import { EnvNotFoundException } from "./index.ts";

type Env = Record<string, string | undefined>;

// shadow = copie de la prod rejouée en isolement : mêmes gardes, sans sortie (e-mail coupé).
export const HARDENED_ENVS: readonly string[] = ["production", "demo", "shadow"];

// NODE_ENV et APP_ENV sont tous deux contrôlés : un désaccord ne doit pas ouvrir la voie.
export function isHardenedEnv(env: Env = process.env): boolean {
  return [env.NODE_ENV, env.APP_ENV].some((e) => e !== undefined && HARDENED_ENVS.includes(e));
}

export function isShadowEnv(env: Env = process.env): boolean {
  return env.APP_ENV === "shadow";
}

// Services externes coupés en shadow : variable absente = service non configuré, échec à l'usage.
export function env_or_fail_unless_shadow(k: string, env: Env = process.env): string {
  const val = env[k];
  if (val !== undefined) return val;
  if (isShadowEnv(env)) return "";
  throw new EnvNotFoundException(`Env key '${k}' not found`);
}
