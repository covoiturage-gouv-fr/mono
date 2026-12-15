import type { DataTable } from "@/components/observatoire/Frame";
import { hexToRgb, jenks } from "@/helpers/analysis";
import { OBSERVATORY_API_URL } from "@/helpers/api";
import { carpoolerTrips, commutersPer1000CarWorkers } from "@/helpers/mobpro";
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

type RatioClass = (typeof PER_HABITANT_CLASSES)[number];

const d1 = (v: number) => v.toLocaleString("fr-FR", { maximumFractionDigits: 1 });

// Jenks sur les territoires affichés, en attendant des bornes fixes calées sur les communes.
export const commuterClasses = (values: (number | undefined)[]): RatioClass[] =>
  jenks(
    values.filter((v): v is number => v !== undefined).map((ratio) => ({ ratio })),
    "ratio",
    MAP_SEQUENTIAL,
    MAP_SEQUENTIAL.map(() => 10),
  ).map((c) => ({ min: c.val, label: c.max === undefined || c.val === c.max ? d1(c.val) : `${d1(c.val)} à ${d1(c.max)}`, color: c.color }));

const ratioClass = (classes: RatioClass[], value: number | undefined) =>
  value === undefined ? undefined : classes.findLast((c) => value >= c.min);

export const perHabitantClass = (value: number | undefined) => ratioClass(PER_HABITANT_CLASSES, value);

export const commuterClass = (value: number | undefined, classes: RatioClass[]) => ratioClass(classes, value);

/** Équivalent navetteurs pour 1 000 actifs résidents allant travailler en voiture, sur `months` mois. */
export const commutersOf = (d: OccupationDataInterface, months: number): number | undefined =>
  commutersPer1000CarWorkers(
    carpoolerTrips(d.journeys, d.trips),
    d.car_workers == null ? null : Number(d.car_workers),
    months,
  );

/** Polygones des territoires d'une maille (dernier millésime), coloriés côté client. */
export const perimeterTilesUrl = (mesh: string): string =>
  `${OBSERVATORY_API_URL}/perimeters/{z}/{x}/{y}.mvt?${new URLSearchParams({ type: mesh })}`;

const decimal = (v: number | undefined) => (v === undefined ? "—" : v.toLocaleString("fr-FR"));

export const commutersTable = (data: OccupationDataInterface[], months: number): DataTable => ({
  headers: ["Territoire", "Équivalent navetteurs pour 1 000 actifs en voiture", "Trajets covoiturés", "Actifs en voiture (INSEE)"],
  rows: data
    .map((d) => ({ d, ratio: commutersOf(d, months) }))
    .sort((a, b) => (b.ratio ?? -1) - (a.ratio ?? -1))
    .map(({ d, ratio }) => [
      d.libelle,
      decimal(ratio),
      carpoolerTrips(d.journeys, d.trips) ?? "—",
      d.car_workers == null ? "—" : Math.round(Number(d.car_workers)),
    ]),
});

export const perHabitantTable = (data: OccupationDataInterface[]): DataTable => ({
  headers: ["Territoire", "Passagers pour 1 000 habitants", "Passagers", "Population"],
  rows: data
    .map((d) => ({ d, ratio: passengersPerThousand(d.journeys, d.pop) }))
    .sort((a, b) => (b.ratio ?? -1) - (a.ratio ?? -1))
    .map(({ d, ratio }) => [d.libelle, decimal(ratio), Number(d.journeys), d.pop ?? "—"]),
});
