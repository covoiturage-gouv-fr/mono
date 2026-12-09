import { type OperatorTokenInterface } from "@/interfaces/dataInterface";

const MIN = 60_000;
const HOUR = 60 * MIN;

// Une date future (horloge décalée) compte pour 0.
const elapsed = (iso: string, now: Date): number => Math.max(0, now.getTime() - new Date(iso).getTime());

export const formatAge = (iso: string | null, now: Date): string => {
  if (!iso) return "Inconnue";
  const ms = elapsed(iso, now);
  if (ms < MIN) return "< 1 min";
  if (ms < HOUR) return `${Math.floor(ms / MIN)} min`;
  if (ms < 48 * HOUR) return `${Math.floor(ms / HOUR)} h`;
  return `${Math.floor(ms / (24 * HOUR))} j`;
};

// last_used_at n'est mis à jour qu'une fois par heure : pas de précision sous l'heure.
export const formatLastUsed = (iso: string | null, now: Date): string => {
  if (!iso) return "Jamais";
  if (elapsed(iso, now) < HOUR) return "il y a moins d'1 h";
  return `il y a ${formatAge(iso, now)}`;
};

export const creatorName = (creator: OperatorTokenInterface["created_by"] | undefined): string =>
  creator?.rpc_team
    ? "Équipe RPC"
    : [creator?.firstname, creator?.lastname]
      .map((s) => s?.trim())
      .filter(Boolean)
      .join(" ") || "Inconnu";
