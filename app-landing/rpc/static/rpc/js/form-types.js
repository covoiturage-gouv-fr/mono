import * as prive from "./validation.js";
import * as publicSchema from "./validation-public.js";
import { downloadPrivatePdf } from "./pdf-prive.js";
import { downloadPublicPdf } from "./pdf-public.js";

// Un type d'attestation : règles, clé du brouillon, type du compteur, PDF et mise à jour de l'affichage.
export const FORM_TYPES = {
  prive: {
    schema: prive,
    storageKey: "formLtd",
    honorType: "limited",
    honorEmployer: (values) => values.employer,
    download: downloadPrivatePdf,
    updateView: () => {},
  },
  public: {
    schema: publicSchema,
    storageKey: "formPublic",
    honorType: "public",
    honorEmployer: () => "",
    download: downloadPublicPdf,
    updateView(form, values) {
      const mobility = values.mobility;
      form.elements.mobility_date.closest(".fr-input-group").classList.toggle("fr-hidden", mobility === "no");
      const texts = {
        "mobility-legend": `Départ ou arrivée en ${values.year}`,
        "mobility-date-label": mobility === "in" ? "Date d'arrivée" : "Date de départ",
        "days-certification": `J'utilise le covoiturage pendant au moins le nombre de jours requis en fonction de ma situation pour l'année soit ${values.days || "..."} jours pour l'année ${values.year || "..."} ;`,
      };
      for (const element of form.querySelectorAll("[data-text]")) {
        element.textContent = texts[element.dataset.text];
      }
    },
  },
};
