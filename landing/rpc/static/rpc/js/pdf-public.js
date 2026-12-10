import { downloadPdf } from "./pdf.js";
import { today } from "./helpers.js";

export function downloadPublicPdf(data, templateUrl) {
  return downloadPdf(templateUrl, data.name, ({ draw, drawWrapped }) => {
    draw(data.name, 420, 494);
    draw(data.days, 457, 350);
    draw(data.year, 568, 350);
    draw(data.location, 380, 245);
    draw(today(), 380, 232);

    draw(data.name, 79, 482, 10);
    drawWrapped(data.ministry, 79, 456);
    draw(data.rank, 79, 417, 10);
    drawWrapped(data.home_address, 79, 391);
    drawWrapped(data.work_address, 79, 352);
    drawWrapped(`${data.workshare}%`, 210, 311);

    if (data.mobility !== "no") {
      draw("x", 94, 286);
      draw(data.mobility_date ?? "", 230, 286, 10);
    } else {
      draw("x", 94, 273);
    }
  });
}
