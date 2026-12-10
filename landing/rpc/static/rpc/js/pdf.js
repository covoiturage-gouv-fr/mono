import { PDFDocument, rgb, StandardFonts } from "./pdf-lib.esm.min.js";
import { certFilename } from "./helpers.js";

// Charge le modèle, fournit les primitives de dessin à `render`, ajoute les métadonnées et sérialise.
async function buildPdf(templateUrl, render) {
  const res = await fetch(templateUrl);
  if (!res.ok) throw new Error(`Modèle PDF introuvable (${res.status})`);

  const doc = await PDFDocument.load(await res.arrayBuffer());
  const font = await doc.embedFont(StandardFonts.HelveticaBold);
  const page = doc.getPage(0);
  const black = rgb(0, 0, 0);

  render({
    draw: (text, x, y, size = 11) => page.drawText(text, { x, y, size, font, color: black }),
    drawWrapped: (text, x, y) =>
      page.drawText(text, { x, y, size: 10, font, color: black, maxWidth: 256, lineHeight: 13 }),
    mask: (x, y, width, height) => page.drawRectangle({ x, y, width, height, color: rgb(1, 1, 1) }),
  });

  doc.setTitle("Attestation sur l'honneur de covoiturage");
  doc.setSubject("Attestation sur l'honneur de covoiturage");
  doc.setKeywords(["attestation", "covoiturage"]);
  doc.setProducer("beta.gouv");
  doc.setCreator("");
  doc.setAuthor("Ministère de l'aménagement du territoire et de la décentralisation");

  return doc.save();
}

export async function downloadPdf(templateUrl, name, render) {
  const bytes = await buildPdf(templateUrl, render);
  const url = URL.createObjectURL(new Blob([bytes], { type: "application/pdf" }));
  const link = document.createElement("a");
  link.href = url;
  link.download = certFilename(name);
  document.body.append(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(url);
}
