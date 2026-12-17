import process from "node:process";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "@/lib/test/assert.ts";

import { EtalabBaseAdresseNationaleProvider } from "../providers/index.ts";
import { geo, geoError, insee, inseeError } from "./data.ts";

// Appels réels à une API externe, instables depuis la CI : opt-in.
describe(
  "EtalabBaseAdresseNationaleProvider (API externe)",
  { skip: process.env["APP_TEST_EXTERNAL_API"] !== "true" },
  () => {
    const provider = new EtalabBaseAdresseNationaleProvider();

    it("EtalabBaseAdresseNationaleProvider: positionToInsee", async () => {
      assert.deepStrictEqual(await provider.positionToInsee(insee.position), insee.code);
    });

    it("EtalabBaseAdresseNationaleProvider: positionToInsee not found", async () => {
      await assertRejects(async () => provider.positionToInsee(inseeError.position));
    });

    it("EtalabBaseAdresseNationaleProvider: literalToPosition", async () => {
      const { lat, lon } = await provider.literalToPosition(geo.literal);
      assert.deepStrictEqual(lon, geo.position.lon);
      assert.deepStrictEqual(lat, geo.position.lat);
    });

    it("EtalabBaseAdresseNationaleProvider: literalToPosition error", async () => {
      await assertRejects(async () => provider.literalToPosition(geoError.literal));
    });
  },
);
