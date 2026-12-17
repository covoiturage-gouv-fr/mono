import process from "node:process";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { dexCredentials } from "./credentials.ts";
import { getDexClient } from "./getDexClient.ts";

describe("getDexClient (live Dex gRPC)", () => {
  it("lists, creates and deletes a password", async () => {
    const client = await getDexClient({
      hostname: process.env["DEX_GRPC_HOST"] ?? "localhost",
      port: parseInt(process.env["DEX_GRPC_PORT"] ?? "5557", 10),
      credentials: await dexCredentials({}),
    });
    const email = crypto.randomUUID();
    try {
      const hash = new TextEncoder().encode("$2a$10$2b2cU8CPhOTaGrs1HRQuAueS7JTT5ZHsHSzYiFPm1leZck7Mc8T4W");
      const created = await client.CreatePassword({
        password: { email, username: "operator.application:7", hash, userId: email },
      });
      assert.deepStrictEqual(created.alreadyExists, undefined);

      const found = (await client.ListPasswords({})).passwords?.find((p) => p.email === email);
      assert.deepStrictEqual(found?.username, "operator.application:7");
      assert.deepStrictEqual(found?.userId, email);

      // bytes survive the round trip: bcrypt hash of "password"
      assert.deepStrictEqual((await client.VerifyPassword({ email, password: "password" })).verified, true);

      await client.DeletePassword({ email });
      const after = await client.ListPasswords({});
      assert.deepStrictEqual(after.passwords?.some((p) => p.email === email) ?? false, false);
    } finally {
      await client.DeletePassword({ email }).catch(() => {});
      client.close();
    }
  });

  it("rejects when the server is unreachable", async () => {
    const client = await getDexClient({ hostname: "127.0.0.1", port: 1 });
    await assertRejects(() => client.ListPasswords({}));
    client.close();
  });
});
