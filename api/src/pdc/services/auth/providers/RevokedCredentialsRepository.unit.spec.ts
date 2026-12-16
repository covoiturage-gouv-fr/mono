import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { REVOCATION_TTL_SECONDS, RevokedCredentialsRepository } from "./RevokedCredentialsRepository.ts";

// key -> TTL in seconds, null = no expiry
function fakeRedis(execResult: [Error | null, unknown][] | null = []) {
  const store = new Map<string, number | null>();
  const client = {
    multi() {
      const queued: (() => void)[] = [];
      return {
        set(key: string) {
          queued.push(() => store.set(key, null));
        },
        expire(key: string, ttl: number) {
          queued.push(() => store.has(key) && store.set(key, ttl));
        },
        async exec() {
          queued.forEach((run) => run());
          return execResult;
        },
      };
    },
    async exists(key: string) {
      return store.has(key) ? 1 : 0;
    },
  };
  // deno-lint-ignore no-explicit-any
  return { store, repo: new RevokedCredentialsRepository({ getClient: () => client } as any) };
}

describe("RevokedCredentialsRepository", () => {
  it("marks revoked keys without expiry, then expires them", async () => {
    const { store, repo } = fakeRedis();

    await repo.revoke(["a", "b"]);
    assert.deepStrictEqual(store.get("auth:revoked:a"), null);
    assert.deepStrictEqual(await repo.isRevoked("b"), true);
    assert.deepStrictEqual(await repo.isRevoked("c"), false);

    await repo.expire(["a"]);
    assert.deepStrictEqual(store.get("auth:revoked:a"), REVOCATION_TTL_SECONDS);
    assert.deepStrictEqual(store.get("auth:revoked:b"), null);
  });

  it("does nothing on an empty list", async () => {
    const { store, repo } = fakeRedis();
    await repo.revoke([]);
    assert.deepStrictEqual(store.size, 0);
  });

  it("throws when Redis rejects a command", async () => {
    const { repo } = fakeRedis([[new Error("OOM"), null]]);
    await assertRejects(() => repo.revoke(["a"]), Error, "OOM");
  });
});
