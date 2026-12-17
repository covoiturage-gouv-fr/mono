import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";
import { MetadataLifetime } from "../../../interfaces/index.ts";
import { InMemoryMetadataRepository } from "../../../simulation/InMemoryMetadataRepository.ts";
import { MetadataStore } from "../../entities/MetadataStore.ts";
import { Policy } from "../../entities/Policy.ts";
import { decodeCase, type IsoFixture } from "./regen.ts";
import { type IsoEngine, replayCase } from "./replay.ts";

// Golden outputs computed by the Deno engine (origin/next), see regen.ts to regenerate.
const fixture = JSON.parse(
  readFileSync(new URL("./campaigns.golden.json", import.meta.url), "utf8"),
) as IsoFixture;

const engine = {
  Policy,
  MetadataStore,
  InMemoryMetadataRepository,
  MetadataLifetime,
} as unknown as IsoEngine;

describe("campaign engine matches the golden outputs to the cent", () => {
  for (const [i, c] of fixture.cases.entries()) {
    it(`${c.handler} ${c.mode} (${c.carpools.length} trips)`, async () => {
      const expected = c.expected!;
      const actual = await replayCase(engine, decodeCase(fixture, c), i, fixture.positions);
      assert.deepStrictEqual(actual.params, expected.params, "params");
      assert.strictEqual(actual.rows.length, expected.rows.length, "rows");
      for (const [k, row] of actual.rows.entries()) {
        assert.deepStrictEqual(row, expected.rows[k], `trip ${k}: ${JSON.stringify(c.carpools[k])}`);
      }
      assert.deepStrictEqual(actual.stores, expected.stores, "stored metadata");
    });
  }
});
