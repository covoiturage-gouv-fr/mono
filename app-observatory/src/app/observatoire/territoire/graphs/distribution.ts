import { ChartSeries } from "@/components/observatoire/charts/Chart";
import { Context } from "chartjs-plugin-datalabels";

/**
 * Barres de répartition : nombre de trajets, part du total écrite dans le haut de chaque barre.
 * Commun à la répartition par distance et par type d'incitateur.
 */
export const distributionSeries = (values: number[]) => {
  const total = values.reduce((acc, v) => acc + v, 0);
  const max = Math.max(...values, 0);
  const pct = (value: number) => `${((value * 100) / total).toFixed(1)} %`;
  const series: ChartSeries = {
    label: "trajets",
    data: values,
    color: "#3182bd",
    datalabels: {
      labels: {
        value: {
          anchor: "end",
          // Dans le haut de la barre ; au-dessus quand la barre est trop basse pour contenir le texte.
          align: (context: Context) =>
            Number(context.dataset.data[context.dataIndex]) < max * 0.12 ? "end" : "bottom",
          color: "black",
          // Taille du texte proportionnelle au graphique, plafonnée à 12 px.
          font: (context: Context) => {
            const avgSize = Math.round((context.chart.height + context.chart.width) / 2);
            return { size: Math.min(12, Math.round(avgSize / 24)) };
          },
          formatter: pct,
        },
      },
    },
  };
  return { serie: series, pct };
};
