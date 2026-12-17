import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { EDGE_CASES, generateEdgeCases } from "./edgeCases.ts";
import { credentialPlans, exportPlans, honorRows } from "./extras.ts";
import { buildFakeProfile, FAKE_EMPLOYER_PREFIX, FAKE_JOURNEY_PREFIX } from "./scales.ts";

const ref = new Date("2026-12-01T00:00:00Z");
const profile = buildFakeProfile("42", "small", "2026-12-01");
const communes = {
  plateau: [{ arr: "91471", lon: 2.18, lat: 48.69, pop: 1 }, { arr: "91477", lon: 2.24, lat: 48.71, pop: 1 }],
  rhone: [{ arr: "69381", lon: 4.83, lat: 45.77, pop: 1 }],
};

describe("fake / edge cases", () => {
  const trips = generateEdgeCases(profile, ref, communes);

  it("builds every case for every territory, deterministically", () => {
    assert.deepStrictEqual(trips.length, EDGE_CASES.length * profile.territories.length);
    assert.deepStrictEqual(trips, generateEdgeCases(profile, ref, communes));
    assert.deepStrictEqual(new Set(trips.map((t) => t.operator_journey_id)).size, trips.length);
    assert.deepStrictEqual(new Set(trips.map((t) => t.uuid)).size, trips.length);
    assert(trips.every((t) => t.operator_journey_id.startsWith(FAKE_JOURNEY_PREFIX)));
  });

  it("stays in the territory communes and in a known operator", () => {
    const operators = new Set(profile.operators.map((o) => o.key));
    for (const trip of trips) {
      const arr = communes[trip.territory as keyof typeof communes].map((c) => c.arr);
      assert(arr.includes(trip.start_geo_code) && arr.includes(trip.end_geo_code), trip.operator_journey_id);
      assert(operators.has(trip.operator));
      assert(trip.start_datetime < trip.end_datetime && trip.end_datetime < trip.created_at, trip.edge_case);
      assert(new Date(trip.start_datetime) < ref, trip.edge_case);
    }
  });

  it("covers the limits", () => {
    const byCase = new Map(trips.filter((t) => t.territory === "plateau").map((t) => [t.edge_case, t]));
    assert.deepStrictEqual(byCase.get("month_boundary")?.start_datetime, "2026-11-30T22:59:30.000Z");
    assert.deepStrictEqual(byCase.get("min_distance")?.distance, 2_000);
    assert.deepStrictEqual(byCase.get("max_distance")?.distance, 80_000);
    assert.deepStrictEqual(byCase.get("minor_passenger")?.passenger_over_18, false);
    assert.deepStrictEqual(byCase.get("full_car")?.passenger_seats, 4);
    assert.deepStrictEqual(
      new Set(trips.map((t) => t.acquisition_status)),
      new Set(["processed", "terms_violation_error", "received", "failed"]),
    );
  });
});

describe("fake / extras", () => {
  it("dates honor statements in the generated months, with the fake marker", () => {
    const rows = honorRows(profile, ref);
    assert.deepStrictEqual(rows.length, profile.honor);
    assert.deepStrictEqual(rows, honorRows(profile, ref));
    assert(rows.every((r) => r.employer.startsWith(`${FAKE_EMPLOYER_PREFIX} `)));
    assert(rows.every((r) => r.created_at >= "2026-09-01" && r.created_at < "2026-12-01"));
    assert.deepStrictEqual(new Set(rows.map((r) => r.type)), new Set(["public", "limited"]));
  });

  it("plans one export of each status per admin, scoped to the admin", () => {
    const plans = exportPlans(profile, ref);
    const admins = profile.users.filter((u) => u.role.endsWith(".admin"));
    assert.deepStrictEqual(plans.length, admins.length * 3);
    assert.deepStrictEqual(new Set(plans.map((p) => p.uuid)).size, plans.length);
    const plateau = plans.find((p) => p.email.startsWith("plateau.admin@") && p.status === "success");
    assert.deepStrictEqual(plateau?.target, "territory");
    assert.deepStrictEqual(plateau?.geo_selector, { epci: ["200056232"] });
    assert.match(plateau?.filename ?? "", /^fake\/.+\.zip$/);
    const failure = plans.find((p) => p.email.startsWith("alpha.admin@") && p.status === "failure");
    assert.deepStrictEqual([failure?.target, failure?.operator, failure?.filename], ["operator", "alpha", null]);
    assert.deepStrictEqual(plans.find((p) => p.email.startsWith("registre.admin@"))?.target, "datagouv");
  });

  it("gives stable and distinct API key ids", () => {
    const plans = credentialPlans(profile);
    assert.deepStrictEqual(plans.length, profile.operators.length * profile.credentialsPerOperator);
    assert.deepStrictEqual(plans, credentialPlans(profile));
    assert.notDeepStrictEqual(plans, credentialPlans(buildFakeProfile("43", "small", "2026-12-01")));
  });
});
