import { IncentiveDataInterface } from "@/interfaces/observatoire/dataInterfaces";

export const INCENTIVE_LABELS = [
  "Collectivité seule",
  "Collectivité et opérateur",
  "Opérateur seul",
  "Autres financeurs",
  "Sans incitation",
];

const GROUPS = [
  "carpools_collectivite_only",
  "carpools_collectivite_operator",
  "carpools_operator_only",
  "carpools_other",
  "no_incentive",
] as const;

type Count = number | string | null | undefined;

/** Trajets par groupe de financeurs, disjoints : leur somme fait le total des trajets. */
export const incentiveGroups = (
  row: Partial<Record<keyof IncentiveDataInterface, Count>> | undefined,
): number[] => (row ? GROUPS.map((k) => Number(row[k] ?? 0)) : []);
