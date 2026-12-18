import process from "node:process";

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
