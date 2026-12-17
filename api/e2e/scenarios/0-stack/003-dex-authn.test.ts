import assert from "node:assert/strict";
import { beforeEach, describe, it } from "node:test";
import { assertObjectMatch } from "#/lib/test/assert.ts";
import { OPERATOR_EMAIL, OPERATOR_PASSWORD, SUPPORTED_VERSIONS, UNSUPPORTED_VERSIONS } from "../../config.ts";
import { API } from "../../lib/API.ts";
import { createOperatorJourney, toV3_5 } from "../../lib/journey.ts";
import { regex_datetime, regex_uuidV4 } from "../../lib/regex.ts";
import type { CreateJourneyResponse, CreateJourneyResult } from "../../lib/types.ts";

describe("DEX Authentication", () => {
  const http = new API();

  beforeEach(async () => {
    const operator = await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
    const { access_key, secret_key } = await http.createCredentials(operator.operator_id);
    await http.authenticate(access_key, secret_key);
  });

  it("should be authenticated", async () => {
    // cookie-only authentication
    http.clearAccessToken();
    const response = await http.get<Record<string, unknown>>("/auth/me");
    assert.deepStrictEqual(response.status, 200);
    assert.notStrictEqual(response.body, undefined);
    assertObjectMatch(response.body, {
      operator_id: 1,
      role: "operator.admin",
    });
  });

  for (const version of SUPPORTED_VERSIONS) {
    it(`should be authenticated with ${version} API`, async () => {
      const journey = await createOperatorJourney();
      const payload = version === "v3.5" ? toV3_5(journey) : journey;
      const response = await http.post<CreateJourneyResponse | CreateJourneyResult>(`/${version}/journeys`, payload);
      assert.notStrictEqual(response.body, undefined);

      if (version === "v3.5") {
        // v3.5+ : réponse brute, erreurs en problem+json
        assert.deepStrictEqual(response.status, 201);
        const body = response.body as CreateJourneyResult;
        assert.match(body.operator_journey_id, regex_uuidV4);
        assert.match(body.created_at, regex_datetime);
      } else if ("result" in response.body) {
        assert.notStrictEqual(response.body.result, undefined);
        assert.notStrictEqual(response.body.result.data, undefined);
        assert.match(response.body.result.data.operator_journey_id, regex_uuidV4);
        assert.match(response.body.result.data.created_at, regex_datetime);
      } else if ("error" in response.body) {
        console.error(response.body.error);
        throw new Error(response.body.error?.message || "Unknown error");
      }
    });
  }

  for (const version of UNSUPPORTED_VERSIONS) {
    it(`should not be authenticated with ${version} API`, async () => {
      const response = await http.post(`/${version}/journeys`, await createOperatorJourney());
      assert.strictEqual(response.ok, false);
      assert.deepStrictEqual(response.status, 404);
    });
  }
});
