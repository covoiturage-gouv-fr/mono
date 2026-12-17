import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertObjectMatch } from "#/lib/test/assert.ts";
import { OPERATOR_EMAIL, OPERATOR_PASSWORD } from "../../config.ts";
import { API } from "../../lib/API.ts";
import { regex_jwt } from "../../lib/regex.ts";

/**
 * Based on the operator credentials from the APIE2E_AUTH_* env vars (see e2e/config.ts)
 * Make sure creating credentials works for the operator.
 *
 * Credentials = access_key + secret_key
 */
describe("Credentials Authentication", () => {
  it("should authenticate an operator", async () => {
    const http = new API();
    const operator = await http.callback<Record<string, unknown>>(OPERATOR_EMAIL, OPERATOR_PASSWORD);

    assertObjectMatch(operator, {
      operator_id: 1,
      role: "operator.admin",
      email: OPERATOR_EMAIL,
    });
  });

  it("should create credentials and authenticate with them", async () => {
    const http = new API();
    const operator = await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
    const credentials = await http.createCredentials(operator.operator_id);
    assert.equal(typeof credentials.access_key, "string");
    assert.equal(typeof credentials.secret_key, "string");

    // Verify that the credentials can be used to authenticate
    await http.authenticate(credentials.access_key, credentials.secret_key);
    assert.notStrictEqual(http.token, undefined);
    assert.match(http.token!, regex_jwt);
    http.clearAccessToken();

    // Read credentials
    const readCredentials = await http.readCredentials(operator.operator_id);
    assert.notStrictEqual(readCredentials, undefined);
    assert.ok(readCredentials.length > 0);
    assertObjectMatch(readCredentials[0], {
      operator_id: operator.operator_id,
      role: "operator.application",
    });
    assert.equal(typeof readCredentials[0].token_id, "string");
  });

  it("should create, read and delete credentials", async () => {
    const http = new API();
    const operator = await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
    const credentials = await http.createCredentials(operator.operator_id);
    assert.equal(typeof credentials.access_key, "string");
    assert.equal(typeof credentials.secret_key, "string");

    // Read credentials
    const list = await http.readCredentials(operator.operator_id);
    assert.notStrictEqual(list, undefined);
    assert.ok(list.length > 0);
    assertObjectMatch(list[0], {
      operator_id: operator.operator_id,
      role: "operator.application",
    });
    assert.equal(typeof list[0].token_id, "string");

    // Delete credentials
    const { operator_id, token_id } = list[0];
    await http.deleteCredentials(operator_id, token_id!);

    // Verify deletion
    const updatedCredentials = await http.readCredentials(operator.operator_id);
    assert.strictEqual(updatedCredentials.filter((i) => i.token_id === token_id).length, 0);
  });
});
