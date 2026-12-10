import { downloadPdf } from "./pdf.js";
import { today } from "./helpers.js";

export function downloadPrivatePdf(data, templateUrl) {
  return downloadPdf(templateUrl, data.name, ({ draw, mask }) => {
    draw(data.name, 80, 650);
    draw(data.address, 140, 620);
    draw(data.employer, 140, 589);
    draw(`${data.workshare}%`, 220, 559);

    if (data.distance) {
      draw("x", 128, 401.5);
      draw(data.distance, 418, 402);
    } else {
      mask(125, 442, 400, 18);
    }

    if (data.days) {
      draw(data.days, 225, 381);
      draw("x", 128, 381);
    } else {
      mask(125, 377, 400, 18);
    }

    if (!data.distance && !data.days) {
      mask(70, 425, 140, 18);
    }

    draw(data.location, 120, 239);
    draw(today(), 120, 218);
  });
}
