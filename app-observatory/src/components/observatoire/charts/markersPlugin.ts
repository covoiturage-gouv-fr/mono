import { Plugin } from "chart.js";

export interface DrawnMarker {
  index: number;
  caption: string;
  color: string;
  dashed: boolean;
}

// Traits verticaux sur des abscisses choisies (mois comparés), même principe que goalLinePlugin.
// Configuré via `options.plugins.reperes` (`{ reperes: RepereTrace[] }`).
export const markersPlugin: Plugin<"line" | "bar"> = {
  id: "reperes",
  afterDatasetsDraw(chart, _args, options) {
    const { markers } = options as { markers?: DrawnMarker[] };
    const x = chart.scales.x;
    if (!markers?.length || !x) return;
    const {
      ctx,
      chartArea: { top, bottom, left, right },
    } = chart;
    ctx.save();
    for (const r of markers) {
      const xPos = x.getPixelForValue(r.index);
      ctx.beginPath();
      ctx.setLineDash(r.dashed ? [4, 3] : []);
      ctx.lineWidth = 1.5;
      ctx.strokeStyle = r.color;
      ctx.moveTo(xPos, top);
      ctx.lineTo(xPos, bottom);
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = "#161616";
      ctx.font = "bold 12px Marianne, sans-serif";
      // Près des bords, l'étiquette s'aligne vers l'intérieur pour ne pas être coupée.
      ctx.textAlign = xPos > right - 40 ? "right" : xPos < left + 40 ? "left" : "center";
      ctx.textBaseline = "bottom";
      ctx.fillText(r.caption, xPos, top - 4);
    }
    ctx.restore();
  },
};
