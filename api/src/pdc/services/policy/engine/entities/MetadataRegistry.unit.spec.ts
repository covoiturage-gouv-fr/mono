import type { Timezone } from "#/pdc/providers/validator/types.ts";
import assert from "node:assert/strict";
import { it } from "node:test";
import { MetadataLifetime } from "../../interfaces/index.ts";
import { MetadataRegistry } from "./MetadataRegistry.ts";

function keyOf(datetime: string, lifetime: MetadataLifetime, tz?: Timezone): string {
  const registry = MetadataRegistry.create(1, new Date(datetime), tz);
  registry.register({ uuid: "u", name: "m", scope: "s", lifetime });
  return registry.export()[0].key;
}

it("day key follows the campaign timezone in winter", () => {
  assert.deepStrictEqual(keyOf("2026-10-31T23:30:00Z", MetadataLifetime.Day), "m.s.day.1-10-2026");
});

it("day key follows the campaign timezone in summer", () => {
  assert.deepStrictEqual(keyOf("2026-07-14T22:30:00Z", MetadataLifetime.Day), "m.s.day.15-6-2026");
});

it("month key follows the campaign timezone", () => {
  assert.deepStrictEqual(keyOf("2026-10-31T23:30:00Z", MetadataLifetime.Month), "m.s.month.10-2026");
});

it("year key follows the campaign timezone", () => {
  assert.deepStrictEqual(keyOf("2026-12-31T23:30:00Z", MetadataLifetime.Year), "m.s.year.2027");
});

it("uses the given timezone over the default", () => {
  assert.deepStrictEqual(keyOf("2026-10-31T23:30:00Z", MetadataLifetime.Day, "UTC"), "m.s.day.31-9-2026");
});

it("keeps campaign and carpool keys untouched", () => {
  assert.deepStrictEqual(keyOf("2026-10-31T23:30:00Z", MetadataLifetime.Always), "m.s.campaign.global");
  assert.deepStrictEqual(keyOf("2026-10-31T23:30:00Z", MetadataLifetime.Carpool), "m.s.carpool.-1");
});
