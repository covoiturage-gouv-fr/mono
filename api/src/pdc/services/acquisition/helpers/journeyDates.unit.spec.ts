import { assertEquals, assertThrows } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { assertJourneyDates, assertJourneyDatesLegacy, assertJourneyNotExpired, termsProblem } from "./journeyDates.ts";

const now = new Date("2026-12-07T12:00:00Z");
const at = (s: string) => new Date(s);

describe("journeyDates", () => {
  describe("legacy (v3 à v3.4)", () => {
    it("garde le message et le code historiques", () => {
      const e = assertThrows(() =>
        assertJourneyDatesLegacy({ start: at("2026-12-07T13:00:00Z"), end: at("2026-12-07T14:00:00Z"), now })
      ) as { rpcError: { code: number; data: string } };
      assertEquals(e.rpcError.code, -32700);
      assertEquals(e.rpcError.data, "Journeys cannot happen in the future");
    });
    it("accepte des dates cohérentes", () => {
      assertJourneyDatesLegacy({ start: at("2026-12-07T10:00:00Z"), end: at("2026-12-07T11:00:00Z"), now });
    });
  });

  describe("v3.5", () => {
    const code = (fn: () => void) => (assertThrows(fn) as { rpcError: { code: number; data: string } }).rpcError;

    it("dit que la fin est dans le futur", () => {
      const e = code(() =>
        assertJourneyDates({ start: at("2026-12-07T10:00:00Z"), end: at("2026-12-07T13:00:00Z"), now })
      );
      assertEquals(e, {
        code: -32602,
        data: "La fin du trajet ne peut pas être dans le futur",
        message: "Invalid params",
      });
    });
    it("dit que le départ suit la fin", () => {
      const e = code(() =>
        assertJourneyDates({ start: at("2026-12-07T11:00:00Z"), end: at("2026-12-07T10:00:00Z"), now })
      );
      assertEquals(e.data, "Le début du trajet ne peut pas être postérieur à sa fin");
      assertEquals(e.code, -32602);
    });
    it("accepte des dates cohérentes", () => {
      assertJourneyDates({ start: at("2026-12-07T10:00:00Z"), end: at("2026-12-07T11:00:00Z"), now });
    });
  });

  describe("expiration (PATCH v3.5)", () => {
    it("refuse un départ de plus de 24 h comme POST /journeys", () => {
      const e = assertThrows(() => assertJourneyNotExpired({ start: at("0000-01-01T00:00:00Z"), now })) as {
        rpcError: { code: number; data: { terms_violation_labels: string[] } };
      };
      assertEquals(e.rpcError.code, -32422);
      assertEquals(e.rpcError.data.terms_violation_labels, ["expired"]);
      assertEquals((e as unknown as { problem: { type: string } }).problem.type, "journey-expired");
    });
    it("accepte un départ de moins de 24 h", () => {
      assertJourneyNotExpired({ start: at("2026-12-06T13:00:00Z"), now });
    });
  });
});

describe("termsProblem", () => {
  it("journey-expired dès que le motif expired est présent", () => {
    assertEquals(termsProblem(["distance_too_short", "expired"])?.type, "journey-expired");
  });
  it("sinon le type terms-violation par défaut", () => {
    assertEquals(termsProblem(["too_many_trips_by_day"]), undefined);
  });
});
