import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { BASELINE, LEGACY_LAST, planMigrations } from "./migrations.ts";

const AUTH = "/20261209110000-create-auth-credentials";
const possible = [AUTH, BASELINE];

describe("planMigrations", () => {
  it("runs the baseline then the later migrations on an empty database", () => {
    assert.deepEqual(planMigrations(possible, new Set()), { markBaseline: false, todo: [BASELINE, AUTH] });
  });

  it("marks the baseline without running it on a legacy database", () => {
    const done = new Set(["flash:20250120_data.pgsql", "/20190101100100-application", LEGACY_LAST]);
    assert.deepEqual(planMigrations(possible, done), { markBaseline: true, todo: [AUTH] });
  });

  it("does not replay a post-baseline migration already run on a legacy database", () => {
    assert.deepEqual(planMigrations(possible, new Set([LEGACY_LAST, AUTH])), { markBaseline: true, todo: [] });
  });

  it("does nothing once everything ran", () => {
    const done = new Set([LEGACY_LAST, BASELINE, AUTH]);
    assert.deepEqual(planMigrations(possible, done), { markBaseline: false, todo: [] });
  });

  it("refuses a legacy database behind the last legacy migration", () => {
    assert.throws(() => planMigrations(possible, new Set(["/20190101100100-application"])), /antérieur/);
  });

  it("ignores the legacy flash row alone", () => {
    const done = new Set(["flash:20250120_data.pgsql"]);
    assert.deepEqual(planMigrations(possible, done), { markBaseline: false, todo: [BASELINE, AUTH] });
  });
});
