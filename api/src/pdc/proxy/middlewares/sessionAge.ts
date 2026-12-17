import type { Request } from "dep:express";

// regenerate : supprime l'entrée du store et laisse une session vide valide pour les handlers suivants.
// express-session repousse le TTL Redis à chaque requête : le plafond absolu se contrôle sur l'heure de connexion.
export async function enforceSessionAge(req: Request, maxAge: number, now = Date.now()): Promise<void> {
  const session = req.session;
  if (!session?.user) return;

  const loggedInAt = session.logged_in_at;
  if (typeof loggedInAt === "number" && now - loggedInAt < maxAge) return;

  await new Promise<void>((resolve) => session.regenerate(() => resolve()));
}
