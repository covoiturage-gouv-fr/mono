import { assertEquals, assertThrows } from "dep:assert";
import { afterEach, describe, it } from "dep:testing-bdd";
import { ForbiddenException } from "@/ilos/common/index.ts";
import { assertCallerHasScope, dayWindow } from "./JourneysScope.ts";

describe("assertCallerHasScope", () => {
  it("laisse passer un territoire, un opérateur ou un compte registry", () => {
    assertCallerHasScope({ territory_id: 1, role: "territory.user" });
    assertCallerHasScope({ operator_id: 2, role: "operator.application" });
    assertCallerHasScope({ role: "registry.admin" });
  });

  it("refuse un compte partenaire sans périmètre", () => {
    assertThrows(() => assertCallerHasScope({ role: "territory.admin" }), ForbiddenException);
    assertThrows(() => assertCallerHasScope({ role: "operator.user" }), ForbiddenException);
    assertThrows(() => assertCallerHasScope({}), ForbiddenException);
  });
});

describe("dayWindow", () => {
  const RealDate = Date;

  afterEach(() => {
    globalThis.Date = RealDate;
  });

  it("va de la date moins 2 mois à la date", () => {
    assertEquals(dayWindow(new Date("2026-11-30T12:00:00Z")), { from: "2026-09-30", to: "2026-11-30" });
  });

  it("utilise aujourd'hui sans date", () => {
    class FixedDate extends RealDate {
      constructor(...args: unknown[]) {
        // deno-lint-ignore no-explicit-any
        super(...(args.length ? args : ["2026-12-04T10:00:00Z"]) as [any]);
      }
    }
    globalThis.Date = FixedDate as DateConstructor;
    assertEquals(dayWindow(), { from: "2026-10-04", to: "2026-12-04" });
  });

  it("reste stable près de minuit UTC (jours calculés en UTC)", () => {
    assertEquals(dayWindow(new Date("2026-11-30T23:30:00Z")), { from: "2026-09-30", to: "2026-11-30" });
    assertEquals(dayWindow(new Date("2026-12-01T00:30:00Z")), { from: "2026-10-01", to: "2026-12-01" });
  });
});
