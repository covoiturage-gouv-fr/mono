import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { runAndExit } from "./index.ts";

function setup() {
  const exits: number[] = [];
  return { exits, exit: (code?: number) => void exits.push(code ?? 0) };
}

describe("runAndExit", () => {
  it("exits 0 after shutdown when the command succeeds", async () => {
    const { exits, exit } = setup();
    const calls: string[] = [];
    await runAndExit(
      () => Promise.resolve(void calls.push("run")),
      () => Promise.resolve(void calls.push("shutdown")),
      { exit },
    );
    assertEquals(calls, ["run", "shutdown"]);
    assertEquals(exits, [0]);
  });

  it("exits 1 after shutdown when the command fails", async () => {
    const { exits, exit } = setup();
    let shutdown = false;
    await runAndExit(
      () => Promise.reject(new Error("boom")),
      () => Promise.resolve(void (shutdown = true)),
      { exit },
    );
    assertEquals(shutdown, true);
    assertEquals(exits, [1]);
  });

  it("exits 1 when shutdown fails", async () => {
    const { exits, exit } = setup();
    await runAndExit(() => Promise.resolve(), () => Promise.reject(new Error("boom")), { exit });
    assertEquals(exits, [1]);
  });

  it("exits anyway when shutdown hangs, keeping the command code", async () => {
    const { exits, exit } = setup();
    await runAndExit(() => Promise.resolve(), () => new Promise(() => {}), { exit, maxShutdownMs: 10 });
    assertEquals(exits, [0]);
  });
});
