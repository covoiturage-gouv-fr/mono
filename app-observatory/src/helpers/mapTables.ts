import type { DataTable } from "@/components/observatoire/Frame";
import { AnalysisInterface } from "@/interfaces/observatoire/helpersInterfaces";
import { getLegendClasses } from "@/helpers/analysis";
import { carpoolersPer1000CarWorkers, highPotential } from "@/helpers/mobpro";
import {
  AiresCovoiturageDataInterface,
  DensityDataInterface,
  FluxDataInterface,
  OccupationDataInterface,
} from "@/interfaces/observatoire/dataInterfaces";

// Équivalents texte des cartes (RGAA 1.x) : les mêmes données que la carte, triées.
// L'API renvoie certains nombres en chaîne, d'où les Number().

const table = (headers: string[], rows: DataTable["rows"]): DataTable => ({ headers, rows });

export const flowsTable = (data: FluxDataInterface[]): DataTable =>
  table(
    ["Trajet", "Passagers transportés", "Distance parcourue (km)"],
    [...data]
      .sort((a, b) => Number(b.passengers) - Number(a.passengers))
      .map((d) => [`${d.ter_1} – ${d.ter_2}`, Number(d.passengers), Math.round(Number(d.distance))]),
  );

const percent = (v: number) => `${v.toLocaleString("fr-FR", { minimumFractionDigits: 1, maximumFractionDigits: 1 })} %`;

const d1 = (v: number) => v.toLocaleString("fr-FR", { minimumFractionDigits: 1, maximumFractionDigits: 1 });

export type LinksSort = "passengers" | "potential";

/**
 * Liaisons : part des passagers de toutes les liaisons publiées, actifs INSEE allant travailler en voiture
 * et passagers par mois pour 100 d'entre eux. « potential » : fort potentiel d'abord, puis par actifs.
 */
export const linksTable = (
  data: FluxDataInterface[],
  limit: number,
  { months = 1, sort = "passengers" }: { months?: number; sort?: LinksSort } = {},
): DataTable => {
  const total = data.reduce((s, d) => s + Number(d.passengers), 0);
  const links = data.map((d) => {
    const carWorkers = d.car_workers === null || d.car_workers === undefined ? null : Number(d.car_workers);
    return { d, carWorkers, index: carpoolersPer1000CarWorkers(Number(d.passengers), carWorkers, months) };
  });
  const hot = highPotential(links);
  const ranked = links.map((l, i) => ({ ...l, hot: hot[i] }));
  const byPassengers = (a: (typeof ranked)[0], b: (typeof ranked)[0]) => Number(b.d.passengers) - Number(a.d.passengers);
  const byPotential = (a: (typeof ranked)[0], b: (typeof ranked)[0]) =>
    Number(b.hot) - Number(a.hot) || (b.carWorkers ?? -1) - (a.carWorkers ?? -1) || byPassengers(a, b);
  return table(
    [
      "Liaison",
      "Passagers transportés",
      "Part des passagers",
      "Distance moyenne (km)",
      "Actifs en voiture (INSEE)",
      "Actifs covoiturés pour 1 000 actifs en voiture",
    ],
    ranked
      .sort(sort === "potential" ? byPotential : byPassengers)
      .slice(0, limit)
      .map(({ d, carWorkers, index, hot }) => {
        const passengers = Number(d.passengers);
        const indexText = index === undefined ? "—" : d1(index);
        return [
          `${d.ter_1} – ${d.ter_2}`,
          passengers,
          total ? percent((100 * passengers) / total) : "—",
          passengers ? Math.round(Number(d.distance) / passengers) : "—",
          carWorkers === null ? "—" : Math.round(carWorkers),
          hot ? { value: indexText, badge: "fort potentiel" } : indexText,
        ];
      }),
  );
};

export const occupationTable = (data: OccupationDataInterface[]): DataTable =>
  table(
    ["Territoire", "Véhicules partagés", "Taux d’occupation"],
    [...data]
      .sort((a, b) => Number(b.journeys) - Number(a.journeys))
      .map((d) => [
        d.libelle,
        Number(d.journeys),
        Number(d.occupation_rate).toLocaleString("fr-FR", { maximumFractionDigits: 2 }),
      ]),
  );

// Valeurs absentes (null dans la base des aires) triées en dernier.
const compare = (a: string | null, b: string | null) =>
  a === null || b === null ? Number(a === null) - Number(b === null) : a.localeCompare(b, "fr");

export const parkingAreasTable = (data: AiresCovoiturageDataInterface[]): DataTable =>
  table(
    ["Aire", "Commune", "Type", "Places"],
    [...data]
      .sort((a, b) => compare(a.com_lieu, b.com_lieu) || compare(a.nom_lieu, b.nom_lieu))
      .map((d) => [d.nom_lieu ?? "Sans nom", d.com_lieu ?? "Non renseignée", d.type ?? "", Number(d.nbre_pl)]),
  );

// Des milliers de mailles sans nom : on décrit la répartition par classe de la légende, ce que montre la carte.
export const densityTable = (data: DensityDataInterface[], analysis: AnalysisInterface[]): DataTable => {
  const total = data.reduce((s, d) => s + d.count, 0);
  const labels = getLegendClasses(analysis, "interval");
  return table(
    ["Départs et arrivées par maille", "Nombre de mailles", "Part des départs et arrivées"],
    analysis.map((c, i) => {
      const cells = data.filter((d) => d.count >= c.val && d.count <= (c.max ?? Infinity));
      const classSum = cells.reduce((s, d) => s + d.count, 0);
      return [labels[i].val, cells.length, `${Math.round((100 * classSum) / total)} %`];
    }),
  );
};
