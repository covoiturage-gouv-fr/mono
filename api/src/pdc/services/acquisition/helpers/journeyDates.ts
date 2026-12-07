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
    throw new InvalidParamsException("Journey end cannot be in the future");
  }
  if (start > end) {
    throw new InvalidParamsException("Journey start cannot be after its end");
  }
}

// Même refus que POST /journeys pour un départ de plus de 24 h.
export function assertJourneyNotExpired({ start, now = new Date() }: Pick<Dates, "start" | "now">): void {
  if (differenceInHours(now, start) > 24) {
    throw new UnprocessableRequestException({
      terms_violation_labels: ["expired"],
      terms_violation_error_details: [{ label: "expired" }],
    });
  }
}
