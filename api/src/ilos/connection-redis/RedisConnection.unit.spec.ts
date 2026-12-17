import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import type { Redis } from "dep:redis";
import { RedisConnection } from "./RedisConnection.ts";

class FakeClientConnection extends RedisConnection {
  private readonly fake: Record<string, unknown>;
  constructor(fake: Record<string, unknown>) {
    super("redis://unused");
    this.fake = fake;
    this.client = this.fake as unknown as Redis;
  }
  protected override buildClient(): Redis {
    return this.fake as unknown as Redis;
  }
}

describe("RedisConnection down", () => {
  it("closes a client that never became ready", async () => {
    const connection = new RedisConnection("redis://redis.invalid:6379");
    await connection.init();
    await connection.down();
    assert.deepStrictEqual(connection.getClient().status, "end");
  });

  it("resolves when the client is waiting to reconnect", async () => {
    const connection = new RedisConnection("redis://redis.invalid:6379");
    await connection.init();
    await new Promise((resolve) => connection.getClient().once("reconnecting", resolve));
    await connection.down();
  });

  it("quits a ready client without disconnecting", async () => {
    const calls: string[] = [];
    const connection = new FakeClientConnection({
      status: "ready",
      quit: () => (calls.push("quit"), Promise.resolve("OK")),
      disconnect: () => calls.push("disconnect"),
    });
    await connection.down();
    assert.deepStrictEqual(calls, ["quit"]);
  });

  it("disconnects when quit hangs", async () => {
    const calls: string[] = [];
    const connection = new FakeClientConnection({
      status: "ready",
      quit: () => new Promise(() => {}),
      disconnect: () => calls.push("disconnect"),
    });
    await connection.down(10);
    assert.deepStrictEqual(calls, ["disconnect"]);
  });

  it("does nothing on an ended client", async () => {
    const calls: string[] = [];
    const connection = new FakeClientConnection({
      status: "end",
      quit: () => calls.push("quit"),
      disconnect: () => calls.push("disconnect"),
    });
    await connection.down();
    assert.deepStrictEqual(calls, []);
  });
});
