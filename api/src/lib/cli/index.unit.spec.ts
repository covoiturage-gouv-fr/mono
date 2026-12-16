import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import process from "node:process";
import { PassThrough } from "node:stream";
import { args, confirm } from "./index.ts";

describe("lib/cli", () => {
  it("args() returns the user arguments, without runtime and script path", () => {
    assertEquals(args(), process.argv.slice(2));
  });
});

describe("lib/cli confirm", () => {
  const ask = async (answer: string) => {
    const input = new PassThrough();
    const output = new PassThrough();
    input.end(`${answer}\n`);
    return await confirm("Continuer ?", { input, output });
  };

  it("accepts y and Y only", async () => {
    assertEquals(await ask("y"), true);
    assertEquals(await ask("Y"), true);
    assertEquals(await ask(" y "), true);
  });

  it("defaults to no on empty or any other answer", async () => {
    assertEquals(await ask(""), false);
    assertEquals(await ask("n"), false);
    assertEquals(await ask("oui"), false);
  });

  it("is false when input closes without answer", async () => {
    const input = new PassThrough();
    input.end();
    assertEquals(await confirm("?", { input, output: new PassThrough() }), false);
  });
});
