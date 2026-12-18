import { ForbiddenException, NotFoundException, UnauthorizedException } from "#/ilos/common/index.ts";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertObjectMatch, assertRejects } from "#/lib/test/assert.ts";
import {
  ADMIN_EMAIL,
  ADMIN_PASSWORD,
  OPERATOR_EMAIL,
  OPERATOR_PASSWORD,
  TERRITORY_EMAIL,
  TERRITORY_PASSWORD,
} from "../../config.ts";
import { API } from "../../lib/API.ts";
import { regex_jwt } from "../../lib/regex.ts";

// Jamais attribué : 008 crée puis supprime (soft delete) un opérateur, qui reste lisible.
const MISSING_OPERATOR_ID = 2_147_483_647;

describe("Credentials Creation", () => {
  it("should fail to create credentials for another operator", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
    await assertRejects(() => http.createCredentials(999), ForbiddenException);
  });

  it("should fail a territory trying to create credentials", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    await assertRejects(() => http.createCredentials(1), ForbiddenException);
  });

  it("should fail a super admin creating for a missing operator", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(ADMIN_EMAIL, ADMIN_PASSWORD);
    await assertRejects(() => http.createCredentials(MISSING_OPERATOR_ID), NotFoundException);
  });

  it("should succeed to create credentials as a super admin", async () => {
    const operator_id = 1;
    const http = new API();
    await http.callback<{ operator_id: number }>(ADMIN_EMAIL, ADMIN_PASSWORD);
    const credentials = await http.createCredentials(operator_id);
    assert.equal(typeof credentials.access_key, "string");
    assert.equal(typeof credentials.secret_key, "string");

    // Verify that the credentials can be used to authenticate
    await http.authenticate(credentials.access_key, credentials.secret_key);
    assert.notStrictEqual(http.token, undefined);
    assert.match(http.token!, regex_jwt);
    http.clearAccessToken();

    // Read credentials
    const readCredentials = await http.readCredentials(operator_id);
    assert.notStrictEqual(readCredentials, undefined);
    assert.ok(readCredentials.length > 0);
    assertObjectMatch(readCredentials[0], {
      operator_id: operator_id,
      role: "operator.application",
    });
    assert.equal(typeof readCredentials[0].token_id, "string");
  });

  it("should fail on empty body", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);

    // @ts-expect-error type error to simulate empty body
    await assertRejects(() => http.createCredentials(undefined), ForbiddenException);
  });

  it("should fail on wrong payload", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);

    // @ts-expect-error type error to simulate wrong payload
    await assertRejects(() => http.createCredentials("wrong"), ForbiddenException);
  });
});

describe("Credentials Reading", () => {
  it("should fail to read credentials for another operator", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
    await assertRejects(() => http.readCredentials(999), ForbiddenException);
  });

  it("should fail a territory trying to read credentials", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    await assertRejects(() => http.readCredentials(1), ForbiddenException);
  });

  it("should fail a super admin reading for a missing operator", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(ADMIN_EMAIL, ADMIN_PASSWORD);
    await assertRejects(() => http.readCredentials(MISSING_OPERATOR_ID), NotFoundException);
  });

  it("should succeed to read credentials as a super admin", async () => {
    const operator_id = 1;
    const http = new API();
    await http.callback<{ operator_id: number }>(ADMIN_EMAIL, ADMIN_PASSWORD);
    const credentials = await http.readCredentials(operator_id);
    assert.notStrictEqual(credentials, undefined);
    assert.ok(credentials.length > 0);
    assertObjectMatch(credentials[0], {
      operator_id: operator_id,
      role: "operator.application",
    });
    assert.equal(typeof credentials[0].token_id, "string");
  });
});

describe("Credentials Deletion", () => {
  it("should fail to delete credentials for another operator", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
    await assertRejects(() => http.deleteCredentials(999, "token_id"), ForbiddenException);
  });

  it("should fail a territory trying to delete credentials", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    await assertRejects(() => http.deleteCredentials(1, "token_id"), ForbiddenException);
  });

  it("should fail a super admin deleting for a missing operator", async () => {
    const http = new API();
    await http.callback<{ operator_id: number }>(ADMIN_EMAIL, ADMIN_PASSWORD);
    await assertRejects(() => http.deleteCredentials(MISSING_OPERATOR_ID, "token_id"), NotFoundException);
  });

  it("should succeed to delete credentials as a super admin", async () => {
    const operator_id = 1;
    const http = new API();
    await http.callback<{ operator_id: number }>(ADMIN_EMAIL, ADMIN_PASSWORD);
    const created = await http.createCredentials(operator_id);
    assert.notStrictEqual(created, undefined);

    // delete all credentials for the operator
    for (const credentials of await http.readCredentials(operator_id)) {
      await http.deleteCredentials(operator_id, String(credentials.token_id));
    }

    assert.deepStrictEqual(await http.readCredentials(operator_id), []);

    // Verify that the credentials are no longer valid
    http.clearAccessToken();
    http.clearSessionCookie();
    await assertRejects(() => http.authenticate(created.access_key, created.secret_key), UnauthorizedException);
  });
});
