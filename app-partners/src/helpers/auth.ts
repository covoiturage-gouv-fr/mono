import { Config } from "@/config";
import {
  ADMIN_SCOPE_LABEL,
  type AuthContextProps,
  type Role,
  type RoleKind,
  type RoleLevel,
  type UserInterface,
  type UserScope,
} from "@/interfaces/auth";
import { send } from "@/hooks/send";
import { apiErrorMessage, requestSignal } from "@/hooks/useApi";
import crypto from "crypto";

const PROCONNECT_ACCOUNT_URL = "https://identite.proconnect.gouv.fr/personal-information";

// Page « mes informations » ProConnect : `NEXT_PUBLIC_PC_USER_URI` (bac à sable en démo), production sinon.
export const proconnectAccountUrl = (configured?: string): string =>
  configured !== undefined && configured !== "" ? configured : PROCONNECT_ACCOUNT_URL;

export const generateNonce = () => {
  return crypto.randomBytes(16).toString("hex");
};

export const addParamsToUrl = (url: string, params: object) => {
  const queryString = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    // eslint-disable-next-line @typescript-eslint/no-unsafe-argument
    queryString.append(key, value);
  });
  return `${url}?${queryString.toString()}`;
};

export const labelRole = (role: string) => {
  switch (role) {
    case "registry.admin":
      return "Administrateur RPC";
    case "territory.user":
      return "Utilisateur territoire";
    case "territory.admin":
      return "Administrateur territoire";
    case "operator.user":
      return "Utilisateur opérateur";
    case "operator.admin":
      return "Administrateur opérateur";
    case "registry.user":
      return "Utilisateur RPC";
    case "territory.demo":
      return "Démo territoire";
    case "application.admin":
      return "Administrateur application";
    case "anonymous":
      return "Anonyme";
    default:
      return role;
  }
};

// Rôles que l'API accepte à la création et à la modification d'un compte.
// Les autres (demo, registry.user…) existent en base mais ne s'attribuent pas depuis l'interface.
export const EDITABLE_ROLES: readonly Role[] = [
  "registry.admin",
  "territory.user",
  "territory.admin",
  "operator.user",
  "operator.admin",
];

export const isEditableRole = (role: string): role is Role => (EDITABLE_ROLES as readonly string[]).includes(role);

export const getRolesList = (role: Role) => {
  const group = role.split(".")[0];
  switch (group) {
    case "registry":
      return EDITABLE_ROLES;
    case "territory":
      return EDITABLE_ROLES.filter((r) => r.startsWith("territory"));
    case "operator":
      return EDITABLE_ROLES.filter((r) => r.startsWith("operator"));
    default:
      return [];
  }
};

export const enumTypes = [
  "town",
  "towngroup",
  "district",
  "region",
  "country",
] as const;

export const labelType = (type: string) => {
  switch (type) {
    case "town":
      return "Commune";
    case "towngroup":
      return "AOM";
    case "district":
      return "Département";
    case "region":
      return "Région";
    case "country":
      return "Pays";
    default:
      return type;
  }
};

export const SERVICE_UNAVAILABLE_MESSAGE = "Le service est momentanément indisponible. Réessayez dans quelques instants.";

// Session courante ; undefined sans session valide (401 : expirée ou compte supprimé).
// Toute autre réponse que 200/401 lève une erreur : une panne ne doit pas passer pour une session perdue.
export const getUserSession = async (): Promise<AuthContextProps["user"] | undefined> => {
  const response = await fetch(`${Config.get<string>("auth.domain")}/auth/me`, {
    credentials: "include",
    signal: requestSignal(),
  });
  if (response.status === 401) return undefined;
  if (!response.ok) throw new Error(SERVICE_UNAVAILABLE_MESSAGE);
  try {
    return (await response.json()) as AuthContextProps["user"];
  } catch {
    throw new Error(SERVICE_UNAVAILABLE_MESSAGE);
  }
};

// Bascule le périmètre actif côté serveur ; renvoie le contexte confirmé.
export const postAuthContext = (territory_id: number) =>
  send<{ territory_id: number; label: string }>(
    "POST",
    `${Config.get<string>("auth.domain")}/auth/context`,
    { territory_id },
    (status, body) => (status === 403 ? "Périmètre non autorisé" : apiErrorMessage(status, body)),
  );

// Détruit la session côté API ; renvoie l'URL de déconnexion ProConnect, que le front suit lui-même.
export const postAuthLogout = () =>
  send<{ redirect_url: string }>("POST", `${Config.get<string>("auth.domain")}/auth/logout`);

// Périmètre actif = scope dont l'id correspond au tuple actif de session.
export const getActiveScope = (user?: UserInterface): UserScope | undefined => {
  if (!user?.scopes?.length) return undefined;
  return user.scopes.find((s) =>
    user.operator_id ? s.operator_id === user.operator_id : s.territory_id === user.territory_id,
  );
};

// Territoires entre lesquels basculer : au moins deux, sinon rien à choisir (opérateur = 1:1).
export const switchableScopes = (user: Pick<UserInterface, "scopes"> | undefined, enabled: boolean): UserScope[] => {
  if (!enabled) return [];
  const territories = (user?.scopes ?? []).filter((s) => s.territory_id);
  return territories.length > 1 ? territories : [];
};

// Libellé affichable du périmètre actif (jamais l'ID brut).
export const activeScopeLabel = (user?: UserInterface): string => {
  const scope = getActiveScope(user);
  if (scope) return scope.label;
  if (user?.role === "registry.admin") return ADMIN_SCOPE_LABEL;
  // Le nom de la personne n'est pas un périmètre : pas de repli dessus.
  return user?.organisation ?? "";
};

export function splitRole(role: unknown): [RoleKind, RoleLevel] {
  if (!role || typeof role !== "string") {
    throw new Error("Invalid role");
  }

  const [kind, level] = role.toLowerCase().trim().split(".");
  return [kind as RoleKind, level as RoleLevel];
}

export function isRegistry(role: string | undefined): boolean {
  const [kind] = splitRole(role);
  return kind === "registry";
}

export function isTerritory(role: string | undefined): boolean {
  const [kind] = splitRole(role);
  return kind === "territory";
}

export function isOperator(role: string | undefined): boolean {
  const [kind] = splitRole(role);
  return kind === "operator";
}

export function isAdmin(role: string | undefined): boolean {
  const [, level] = splitRole(role);
  return level === "admin";
}

export function isUser(role: string | undefined): boolean {
  const [, level] = splitRole(role);
  return level === "user";
}
