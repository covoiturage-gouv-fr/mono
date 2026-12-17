// Comptes de test à mot de passe connu : postes de dev et CI seulement.
export const SEED_ENVS = ["local", "test", "dev"] as const;
// Données fictives : en plus, bases de recette et de pentest.
export const FAKE_ENVS = [...SEED_ENVS, "pentest", "recette"] as const;

// L'image de prod pose NODE_ENV=production : refus quel que soit APP_ENV.
export function assertNodeEnvNotProduction(nodeEnv: string | undefined): void {
  if (nodeEnv?.trim().toLowerCase() === "production") {
    throw new Error("NODE_ENV=production : génération refusée");
  }
}

export function assertDataEnv(
  { appEnv, nodeEnv }: { appEnv: string | undefined; nodeEnv: string | undefined },
  allowed: readonly string[],
): void {
  assertNodeEnvNotProduction(nodeEnv);
  const current = appEnv?.trim().toLowerCase();
  if (!current) throw new Error("APP_ENV n'est pas défini : génération refusée");
  if (!allowed.includes(current)) {
    throw new Error(`Génération interdite en '${current}' (autorisés : ${allowed.join(", ")})`);
  }
}
