import assert from "node:assert/strict";
import { beforeEach, describe, it } from "node:test";
import { OPERATOR_EMAIL, OPERATOR_PASSWORD } from "../../config.ts";
import { API } from "../../lib/API.ts";
import { createOperatorJourney } from "../../lib/journey.ts";
import { regex_datetime } from "../../lib/regex.ts";
import type { CreateJourneyResponse } from "../../lib/types.ts";

describe("Journey creation", () => {
  const http = new API();

  beforeEach(async () => {
    const operator = await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
    const { access_key, secret_key } = await http.createCredentials(operator.operator_id);
    if (!http.token) await http.authenticate(access_key, secret_key);
  });

  it("should get a valid operator journey from faker", async () => {
    const journey = await createOperatorJourney();
    assert.notStrictEqual(journey.operator_journey_id, undefined);
    assert.notStrictEqual(journey.operator_trip_id, undefined);
    assert.match(journey.operator_class, /^[ABC]$/);
    assert.notStrictEqual(journey.start, undefined);
    assert.notStrictEqual(journey.start.datetime, undefined);
    assert.ok(new Date(journey.end.datetime).getTime() > new Date(journey.start.datetime).getTime());
    assert.ok(journey.distance > 0);
    assert.notStrictEqual(journey.driver, undefined);
    assert.notStrictEqual(journey.driver.identity, undefined);
    assert.deepStrictEqual(journey.driver.identity.identity_key.length, 64);
    assert.deepStrictEqual(journey.driver.identity.phone_trunc.length, 10);
    assert.notStrictEqual(journey.passenger, undefined);
    assert.notStrictEqual(journey.passenger.identity, undefined);
    assert.deepStrictEqual(journey.passenger.identity.identity_key.length, 64);
    assert.deepStrictEqual(journey.passenger.identity.phone_trunc.length, 10);
  });

  it("should POST a valid operator journey to API v3", async () => {
    const journey = await createOperatorJourney();
    const response = await http.post<CreateJourneyResponse>("/v3/journeys", JSON.stringify(journey));
    assert.deepStrictEqual(response.status, 201);
    assert.notStrictEqual(response.body, undefined);

    if ("result" in response.body) {
      assert.notStrictEqual(response.body.result, undefined);
      assert.notStrictEqual(response.body.result.data, undefined);
      assert.deepStrictEqual(response.body.result.data.operator_journey_id, journey.operator_journey_id);
      assert.match(response.body.result.data.created_at, regex_datetime);
      assert.strictEqual(response.headers.get("set-cookie"), null);
    } else if ("error" in response.body) {
      console.error(response.body.error);
      throw new Error(response.body.error?.message || "Unknown error");
    }
  });
});
