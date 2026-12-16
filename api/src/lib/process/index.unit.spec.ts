import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import sinon from "dep:sinon";
import process from "node:process";
import { catchErrors, cwd, registerGracefulShutdown, registerOnSignal } from "./index.ts";

const tick = (ms = 20) => new Promise((r) => setTimeout(r, ms));
const until = async (cond: () => boolean, max = 1000) => {
  for (let t = 0; t < max && !cond(); t += 10) await tick(10);
};

describe("lib/process", () => {
  const disposers: Array<() => void> = [];
  afterEach(() => {
    disposers.splice(0).forEach((d) => d());
    sinon.restore();
  });

  it("cwd returns the working directory", () => {
    assert.deepStrictEqual(cwd(), process.cwd());
  });

  it("registerOnSignal runs the handler when the signal is received", async () => {
    let called = 0;
    disposers.push(registerOnSignal("SIGUSR2", () => void called++));
    process.kill(process.pid, "SIGUSR2");
    await until(() => called > 0);
    assert.deepStrictEqual(called, 1);
  });

  it("registerOnSignal disposer unregisters the handler", async () => {
    let kept = 0;
    let disposed = 0;
    const other = registerOnSignal("SIGUSR2", () => void kept++);
    const dispose = registerOnSignal("SIGUSR2", () => void disposed++);
    dispose();
    process.kill(process.pid, "SIGUSR2");
    await until(() => kept > 0);
    await tick();
    other();
    assert.deepStrictEqual([kept, disposed], [1, 0]);
  });

  it("registerGracefulShutdown closes handlers on SIGTERM then exits 0", async () => {
    const exits: number[] = [];
    const order: string[] = [];
    disposers.push(registerGracefulShutdown(
      [
        () => Promise.resolve(void order.push("a")),
        () => Promise.resolve(void order.push("b")),
      ],
      0,
      (c) => void exits.push(c),
    ));
    process.kill(process.pid, "SIGTERM");
    await until(() => exits.length > 0);
    assert.deepStrictEqual(order, ["a", "b"]);
    assert.deepStrictEqual(exits, [0]);
  });

  it("registerGracefulShutdown exits 1 when a close handler fails, after running all handlers", async () => {
    const exits: number[] = [];
    const order: string[] = [];
    disposers.push(registerGracefulShutdown(
      [
        () => Promise.reject(new Error("boom")),
        () => Promise.resolve(void order.push("b")),
      ],
      0,
      (c) => void exits.push(c),
    ));
    process.kill(process.pid, "SIGTERM");
    await until(() => exits.length > 1);
    assert.deepStrictEqual(order, ["b"]);
    assert.deepStrictEqual(exits[0], 1);
  });

  it("registerGracefulShutdown forces exit 1 after the timeout (default 30 s)", async () => {
    const clock = sinon.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const exits: number[] = [];
      disposers.push(registerGracefulShutdown([() => new Promise(() => {})], undefined, (c) => void exits.push(c)));
      process.kill(process.pid, "SIGTERM");
      for (let i = 0; i < 200 && clock.countTimers() === 0; i++) await new Promise((r) => setImmediate(r));
      assert.deepStrictEqual(clock.countTimers(), 1);
      clock.tick(29_999);
      assert.deepStrictEqual(exits, []);
      clock.tick(1);
      assert.deepStrictEqual(exits, [1]);
    } finally {
      clock.restore();
    }
  });
});

describe("catchErrors", () => {
  const origUE = process.listeners("uncaughtException");
  const origUR = process.listeners("unhandledRejection");
  let dispose: (() => void) | undefined;
  afterEach(() => {
    dispose?.();
    dispose = undefined;
    sinon.restore();
  });

  it("closes handlers then exits 1 on uncaught exception", async () => {
    const exits: number[] = [];
    const closed: string[] = [];
    dispose = catchErrors([() => Promise.resolve(void closed.push("a"))], {
      timeout: 0,
      exitFn: (c) => void exits.push(c),
    });
    process.emit("uncaughtException", new Error("boom"), "uncaughtException");
    await tick();
    assert.deepStrictEqual(closed, ["a"]);
    assert.deepStrictEqual(exits, [1]);
  });

  it("exits 1 on unhandled rejection by default", async () => {
    const exits: number[] = [];
    dispose = catchErrors([], { timeout: 0, exitFn: (c) => void exits.push(c) });
    process.emit("unhandledRejection", new Error("boom"), Promise.resolve());
    await tick();
    assert.deepStrictEqual(exits, [1]);
  });

  it("closes handlers but does not exit when exitOnUncaughtPromiseException is false", async () => {
    const exits: number[] = [];
    const closed: string[] = [];
    dispose = catchErrors([() => Promise.resolve(void closed.push("a"))], {
      timeout: 0,
      exitOnUncaughtPromiseException: false,
      exitFn: (c) => void exits.push(c),
    });
    process.emit("unhandledRejection", new Error("boom"), Promise.resolve());
    await tick();
    assert.deepStrictEqual(closed, ["a"]);
    assert.deepStrictEqual(exits, []);
  });

  it("keeps exiting 1 when a close handler fails", async () => {
    const exits: number[] = [];
    dispose = catchErrors([() => Promise.reject(new Error("x"))], { timeout: 0, exitFn: (c) => void exits.push(c) });
    process.emit("uncaughtException", new Error("boom"), "uncaughtException");
    await tick();
    assert.deepStrictEqual(exits, [1]);
  });

  it("disposer removes the listeners", () => {
    catchErrors([], { timeout: 0 })();
    assert.deepStrictEqual(process.listeners("uncaughtException"), origUE);
    assert.deepStrictEqual(process.listeners("unhandledRejection"), origUR);
  });
});
