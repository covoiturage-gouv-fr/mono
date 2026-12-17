import assert from "node:assert/strict";
import { describe, it } from "node:test";
import process from "node:process";
import { PassThrough } from "node:stream";
import { args, confirm } from "./index.ts";

describe("lib/cli", () => {
  it("args() returns the user arguments, without runtime and script path", () => {
    assert.deepStrictEqual(args(), process.argv.slice(2));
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
    assert.deepStrictEqual(await ask("y"), true);
    assert.deepStrictEqual(await ask("Y"), true);
    assert.deepStrictEqual(await ask(" y "), true);
  });

  it("defaults to no on empty or any other answer", async () => {
    assert.deepStrictEqual(await ask(""), false);
    assert.deepStrictEqual(await ask("n"), false);
    assert.deepStrictEqual(await ask("oui"), false);
  });

  it("is false when input closes without answer", async () => {
    const input = new PassThrough();
    input.end();
    assert.deepStrictEqual(await confirm("?", { input, output: new PassThrough() }), false);
  });
});
