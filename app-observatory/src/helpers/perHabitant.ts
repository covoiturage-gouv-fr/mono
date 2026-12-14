import type { DataTable } from "@/components/observatoire/Frame";
import { hexToRgb } from "@/helpers/analysis";
import { OBSERVATORY_API_URL } from "@/helpers/api";
import { MAP_SEQUENTIAL } from "@/helpers/palettes";
import { OccupationDataInterface } from "@/interfaces/observatoire/dataInterfaces";

/** Passagers (trajets covoiturés de `occupation`) pour 1 000 habitants, à une décimale. */
export const passengersPerThousand = (passengers: number, pop: number | null | undefined): number | undefined =>
  pop ? Math.round((Number(passengers) / pop) * 10_000) / 10 : undefined;

// Bornes calées sur les quantiles des communes (octobre 2026 : médiane 14, 3e quartile 40, 9e décile 85).
export const PER_HABITANT_CLASSES = [
  { min: 0, label: "moins de 5" },
  { min: 5, label: "5 à 15" },
  { min: 15, label: "15 à 40" },
  { min: 40, label: "40 à 80" },
  { min: 80, label: "80 et plus" },
].map((c, i) => ({ ...c, color: hexToRgb(MAP_SEQUENTIAL[i]) }));

export const perHabitantClass = (value: number | undefined) =>
  value === undefined ? undefined : PER_HABITANT_CLASSES.findLast((c) => value >= c.min);

/** Polygones des territoires d'une maille (dernier millésime), coloriés côté client. */
export const perimeterTilesUrl = (mesh: string): string =>
  `${OBSERVATORY_API_URL}/perimeters/{z}/{x}/{y}.mvt?${new URLSearchParams({ type: mesh })}`;

const decimal = (v: number | undefined) => (v === undefined ? "—" : v.toLocaleString("fr-FR"));

export const perHabitantTable = (data: OccupationDataInterface[]): DataTable => ({
  headers: ["Territoire", "Passagers pour 1 000 habitants", "Passagers", "Population"],
  rows: data
    .map((d) => ({ d, ratio: passengersPerThousand(d.journeys, d.pop) }))
    .sort((a, b) => (b.ratio ?? -1) - (a.ratio ?? -1))
    .map(({ d, ratio }) => [d.libelle, decimal(ratio), Number(d.journeys), d.pop ?? "—"]),
});
