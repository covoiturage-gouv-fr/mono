import { InvalidParamsException, ParseErrorException, UnprocessableRequestException } from "@/ilos/common/index.ts";
import { differenceInHours } from "@/pdc/helpers/dates.helper.ts";

type Dates = { start: Date; end: Date; now?: Date };

// Historique (v3 à v3.4) : même erreur pour une fin future et des dates incohérentes.
export function assertJourneyDatesLegacy({ start, end, now = new Date() }: Dates): void {
  if (end > now || start > end) {
    throw new ParseErrorException("Journeys cannot happen in the future");
  }
}

export function assertJourneyDates({ start, end, now = new Date() }: Dates): void {
  if (end > now) {
    throw new InvalidParamsException("La fin du trajet ne peut pas être dans le futur");
  }
  if (start > end) {
    throw new InvalidParamsException("Le début du trajet ne peut pas être postérieur à sa fin");
  }
}

// Un départ trop ancien prime sur les autres motifs : type dédié, motifs conservés en extension.
export function termsProblem(labels: string[]): { type: string; detail?: string } | undefined {
  return labels.includes("expired")
    ? { type: "journey-expired", detail: "Le départ du trajet date de plus de 24 heures." }
    : undefined;
}

// Même refus que POST /journeys pour un départ de plus de 24 h.
export function assertJourneyNotExpired({ start, now = new Date() }: Pick<Dates, "start" | "now">): void {
  if (differenceInHours(now, start) > 24) {
    throw new UnprocessableRequestException({
      terms_violation_labels: ["expired"],
      terms_violation_error_details: [{ label: "expired" }],
    }, termsProblem(["expired"]));
  }
}
