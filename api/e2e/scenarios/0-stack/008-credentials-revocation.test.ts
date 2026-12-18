import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { ADMIN_EMAIL, ADMIN_PASSWORD, OPERATOR_EMAIL, OPERATOR_PASSWORD } from "../../config.ts";
import { API } from "../../lib/API.ts";
import { faker } from "../../lib/faker.ts";

/**
 * Dex tokens stay valid until `exp` once signed: deleting a key (or its
 * operator) must refuse the tokens it already issued, right away.
 */
const journeys = "/v3.3/journeys?status=ok";

async function issueToken(access_key: string, secret_key: string): Promise<API> {
  const app = new API();
  await app.authenticate(access_key, secret_key);
  return app;
}

describe("Credentials revocation", () => {
  it("refuses a token as soon as its key is deleted", async () => {
    const http = new API();
    const { operator_id } = await http.callback<{ operator_id: number }>(OPERATOR_EMAIL, OPERATOR_PASSWORD);
    const { access_key, secret_key } = await http.createCredentials(operator_id);
    const app = await issueToken(access_key, secret_key);
    assert.strictEqual((await app.get(journeys)).status, 200);

    await http.deleteCredentials(operator_id, access_key);

    assert.strictEqual((await app.get(journeys)).status, 401);
  });

  it("deletes the keys of a deleted operator and refuses their tokens", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const siret = faker.extra.siret();
    const created = await admin.post<{ id: number }>("/v3/dashboard/operator", {
      name: `revocation ${faker.string.alphanumeric(8)}`,
      siret,
    });
    assert.strictEqual(created.status, 200);
    const operator_id = created.body.id;
    assert.strictEqual((await admin.post("/v3/dashboard/operator", { name: "doublon", siret })).status, 409);

    const { access_key, secret_key } = await admin.createCredentials(operator_id);
    const app = await issueToken(access_key, secret_key);
    assert.strictEqual((await app.get(journeys)).status, 200);

    assert.strictEqual((await admin.delete(`/v3/dashboard/operator/${operator_id}`)).status, 200);
    assert.strictEqual((await admin.delete(`/v3/dashboard/operator/${operator_id}`)).status, 404);

    assert.strictEqual((await app.get(journeys)).status, 401);
    await assertRejects(() => issueToken(access_key, secret_key));
    assert.strictEqual((await admin.post("/v3/auth/credentials", { operator_id })).status, 404);
  });
});
