import { OBSERVATORY_API_URL } from "@/helpers/api";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";

export interface TerritoryRef {
  type: PerimeterType;
  code: string;
  libelle: string;
}

export interface TerritoryInfo extends Omit<TerritoryRef, "libelle"> {
  libelle: string | null;
  pop: number | null;
  surface: number | null;
  parents: TerritoryRef[];
}

export interface TerritoryLevel extends TerritoryRef {
  label: string;
  current: boolean;
}

export const territoryInfoUrl = (code: string, type: PerimeterType) =>
  `${OBSERVATORY_API_URL}/territory?${new URLSearchParams({ code, type })}`;

const LEVEL_LABELS: Record<PerimeterType, string> = {
  com: "Commune",
  epci: "Intercommunalité",
  aom: "AOM",
  dep: "Département",
  reg: "Région",
  country: "Pays",
  custom: "Territoire personnalisé",
};

/** Du territoire au pays, dans l'ordre des parents de l'API. */
export const territoryLevels = (
  type: PerimeterType,
  code: string,
  name: string,
  info: TerritoryInfo | undefined,
): TerritoryLevel[] => {
  if (info?.code !== code || info.type !== type) info = undefined;
  const parents = info?.parents ?? [];
  const isArrondissement = type === "com" && parents[0]?.type === "com";
  return [
    {
      type,
      code,
      libelle: info?.libelle ?? name,
      label: isArrondissement ? "Arrondissement" : LEVEL_LABELS[type],
      current: true,
    },
    ...parents.map((p) => ({ ...p, label: LEVEL_LABELS[p.type], current: false })),
  ];
};
