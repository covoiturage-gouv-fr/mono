import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { env_or_default } from "@/lib/env/index.ts";
import { SESSION_KEY_PREFIX } from "@/pdc/proxy/middlewares/sessionMiddleware.ts";
import { Redis } from "dep:redis";
import { SessionRepository } from "./SessionRepository.ts";

describe("SessionRepository.destroyByUser", () => {
  const redisUrl = env_or_default("APP_REDIS_URL", "redis://127.0.0.1:6379");
  let client: Redis;
  let repository: SessionRepository;

  // Config minimale : SessionRepository ne lit que connections.redis.
  const config = { get: (_key: string) => redisUrl } as unknown as ConstructorParameters<typeof SessionRepository>[0];

  const key = (sid: string) => `${SESSION_KEY_PREFIX}${sid}`;

  before(async () => {
    client = new Redis(redisUrl);
    repository = new SessionRepository(config);
    await client.set(key("sid-a"), JSON.stringify({ cookie: {}, user: { _id: 4242 } }));
    await client.set(key("sid-b"), JSON.stringify({ cookie: {}, user: { _id: 4242 } }));
    await client.set(key("sid-c"), JSON.stringify({ cookie: {}, user: { _id: 9999 } }));
  });

  after(async () => {
    await client.del(key("sid-a"), key("sid-b"), key("sid-c"));
    await client.quit();
    await repository.close();
  });

  it("destroys every session of the target user, keeps others", async () => {
    await repository.destroyByUser(4242);

    assert.deepStrictEqual(await client.exists(key("sid-a")), 0);
    assert.deepStrictEqual(await client.exists(key("sid-b")), 0);
    assert.deepStrictEqual(await client.exists(key("sid-c")), 1); // autre user intact
  });

  it("destroyByUsers supprime les sessions de plusieurs users en un passage, garde les autres", async () => {
    await client.set(key("sid-d"), JSON.stringify({ cookie: {}, user: { _id: 5001 } }));
    await client.set(key("sid-e"), JSON.stringify({ cookie: {}, user: { _id: 5002 } }));
    await client.set(key("sid-f"), JSON.stringify({ cookie: {}, user: { _id: 5002 } }));
    await client.set(key("sid-bad"), "pas du json");

    const destroyed = await repository.destroyByUsers([5001, 5002]);

    assert.deepStrictEqual(destroyed, 3);
    assert.deepStrictEqual(await client.exists(key("sid-d"), key("sid-e"), key("sid-f")), 0);
    assert.deepStrictEqual(await client.exists(key("sid-c")), 1);
    assert.deepStrictEqual(await client.exists(key("sid-bad")), 1);
    await client.del(key("sid-bad"));
  });

  it("destroyByUsers avec liste vide ne supprime rien", async () => {
    assert.deepStrictEqual(await repository.destroyByUsers([]), 0);
    assert.deepStrictEqual(await client.exists(key("sid-c")), 1);
  });
});
