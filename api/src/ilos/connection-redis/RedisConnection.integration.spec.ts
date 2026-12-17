import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { env_or_default } from "#/lib/env/index.ts";
import { RedisConnection } from "./RedisConnection.ts";

describe("RedisConnection", () => {
  let connection: RedisConnection | null = null;
  let timeout: ReturnType<typeof setTimeout> | null = null;

  before(() => {
    // lazyConnect is disabled and creating a new RedisConnection instance
    // connects automatically to the Redis server.
    connection = new RedisConnection(
      env_or_default("APP_REDIS_URL", "redis://127.0.0.1:6379"),
    );
  });

  after(async () => {
    timeout && clearTimeout(timeout);
    await connection?.down();
  });

  it("works", async () => {
    const res = await (new Promise((resolve, reject) => {
      const client = connection?.getClient();
      if (!client) return reject("no client");
      client.on("ready", () => {
        resolve("ready");
      });

      // escape on connection failure
      timeout = setTimeout(() => {
        reject("timeout");
      }, 1000);
    }));

    assert.deepStrictEqual(res, "ready");
  });
});
