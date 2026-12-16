import { assertEquals } from "dep:assert";
import { afterEach, describe, it } from "dep:testing-bdd";
import sinon from "dep:sinon";
import process from "node:process";
import { cwd, registerGracefulShutdown, registerOnSignal } from "./index.ts";

const tick = (ms = 20) => new Promise((r) => setTimeout(r, ms));

describe("lib/process", () => {
  const disposers: Array<() => void> = [];
  afterEach(() => {
    disposers.splice(0).forEach((d) => d());
    sinon.restore();
  });

  it("cwd returns the working directory", () => {
    assertEquals(cwd(), process.cwd());
  });

  it("registerOnSignal runs the handler when the signal is received", async () => {
    let called = 0;
    disposers.push(registerOnSignal("SIGUSR2", () => void called++));
    process.kill(process.pid, "SIGUSR2");
    await tick();
    assertEquals(called, 1);
  });

  it("registerOnSignal disposer unregisters the handler", async () => {
    let called = 0;
    const other = registerOnSignal("SIGUSR2", () => void called++);
    const dispose = registerOnSignal("SIGUSR2", () => void called++);
    dispose();
    process.kill(process.pid, "SIGUSR2");
    await tick();
    other();
    assertEquals(called, 1);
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
    await tick();
    assertEquals(order, ["a", "b"]);
    assertEquals(exits, [0]);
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
    await tick();
    assertEquals(order, ["b"]);
    assertEquals(exits[0], 1);
  });

  it("registerGracefulShutdown forces exit 1 after the timeout (default 30 s)", async () => {
    const clock = sinon.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    try {
      const exits: number[] = [];
      disposers.push(registerGracefulShutdown([() => new Promise(() => {})], undefined, (c) => void exits.push(c)));
      process.kill(process.pid, "SIGTERM");
      for (let i = 0; i < 200 && clock.countTimers() === 0; i++) await new Promise((r) => setImmediate(r));
      assertEquals(clock.countTimers(), 1);
      clock.tick(29_999);
      assertEquals(exits, []);
      clock.tick(1);
      assertEquals(exits, [1]);
    } finally {
      clock.restore();
    }
  });
});
