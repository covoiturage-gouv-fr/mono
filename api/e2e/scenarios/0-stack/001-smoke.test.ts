import assert from "node:assert/strict";
import { beforeEach, describe, it } from "node:test";
import { assertObjectMatch } from "#/lib/test/assert.ts";
import { OPERATOR_EMAIL, OPERATOR_PASSWORD } from "../../config.ts";
import { API } from "../../lib/API.ts";

describe("Unauthenticated smoke test", () => {
  const http = new API();

  it("should not expose health on the public port", async () => {
    const response = await http.get("/health");
    assert.strictEqual(response.status, 404);
  });

  it("should return 401 for unauthenticated user", async () => {
    const response = await http.get<{ error: { message: string } }>("/auth/me");
    assert.strictEqual(response.status, 401);
    assert.notStrictEqual(response.body, undefined);
    assert.deepStrictEqual(response.body, {
      id: 1,
      jsonrpc: "2.0",
      error: {
        code: 401,
        data: "Error",
        message: "Unauthorized Error",
      },
    });
  });
});

describe("Authenticated smoke test", () => {
  const http = new API();

  beforeEach(async () => {
    const operator = await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
    const { access_key, secret_key } = await http.createCredentials(operator.operator_id);
    await http.authenticate(access_key, secret_key);
  });

  it("should get a JWT token", async () => {
    assert.notStrictEqual(http.token, undefined);
    assert.match(http.token!, /^ey[a-zA-Z0-9\-_]+\.[a-zA-Z0-9\-_]+\.[a-zA-Z0-9\-_]+$/);
    assert.strictEqual(http.token!.split(".").length, 3);
  });

  it("should get the user's profile", async () => {
    // remove the token otherwise the session
    // will not be loaded from the cookie.
    http.clearAccessToken();
    const response = await http.get<Record<string, unknown>>("/auth/me");
    assert.strictEqual(response.status, 200);

    // informations must match the ones in the dex config-e2e.yaml file
    assertObjectMatch(response.body, {
      operator_id: 1,
      role: "operator.admin",
      email: OPERATOR_EMAIL,
    });
  });
});
