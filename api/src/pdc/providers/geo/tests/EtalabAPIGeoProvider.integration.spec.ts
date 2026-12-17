import process from "node:process";
import { assertEquals, assertRejects } from "dep:assert";
import { describe, it } from "dep:testing-bdd";

import { EtalabAPIGeoProvider } from "../providers/index.ts";
import { insee, inseeError, inseeGeo, inseeGeoError } from "./data.ts";

// Appels réels à une API externe, instables depuis la CI : opt-in.
describe({
  name: "EtalabAPIGeoProvider (API externe)",
  ignore: process.env["APP_TEST_EXTERNAL_API"] !== "true",
}, () => {
  const provider = new EtalabAPIGeoProvider();

  it("EtalabAPIGeoProvider: positionToInsee", async () => {
    assert.deepStrictEqual(await provider.positionToInsee(insee.position), insee.code);
  });

  it("EtalabAPIGeoProvider: positionToInsee not found", async () => {
    await assertRejects(async () => provider.positionToInsee(inseeError.position));
  });

  it("EtalabAPIGeoProvider: inseeToPosition", async () => {
    const { lat, lon } = await provider.inseeToPosition(inseeGeo.code);
    assert.deepStrictEqual(lon, inseeGeo.position.lon);
    assert.deepStrictEqual(lat, inseeGeo.position.lat);
  });

  it("EtalabAPIGeoProvider: inseeToPosition error", async () => {
    await assertRejects(async () => provider.inseeToPosition(inseeGeoError.code));
  });
});
