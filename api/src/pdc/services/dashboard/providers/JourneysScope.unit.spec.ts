import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { dayWindow } from "./JourneysScope.ts";

describe("dayWindow", () => {
  const RealDate = Date;

  afterEach(() => {
    globalThis.Date = RealDate;
  });

  it("va de la date moins 2 mois à la date", () => {
    assert.deepStrictEqual(dayWindow(new Date("2026-11-30T12:00:00Z")), { from: "2026-09-30", to: "2026-11-30" });
  });

  it("utilise aujourd'hui sans date", () => {
    class FixedDate extends RealDate {
      constructor(...args: unknown[]) {
        // deno-lint-ignore no-explicit-any
        super(...(args.length ? args : ["2026-12-04T10:00:00Z"]) as [any]);
      }
    }
    globalThis.Date = FixedDate as DateConstructor;
    assert.deepStrictEqual(dayWindow(), { from: "2026-10-04", to: "2026-12-04" });
  });

  it("reste stable près de minuit UTC (jours calculés en UTC)", () => {
    assert.deepStrictEqual(dayWindow(new Date("2026-11-30T23:30:00Z")), { from: "2026-09-30", to: "2026-11-30" });
    assert.deepStrictEqual(dayWindow(new Date("2026-12-01T00:30:00Z")), { from: "2026-10-01", to: "2026-12-01" });
  });
});
