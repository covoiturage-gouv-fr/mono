import assert from "node:assert/strict";
import { describe, it } from "node:test";
import process from "node:process";
import bodyParser from "body-parser";
import express from "express";
import { type ContextType, ForbiddenException, InvalidParamsException, type KernelInterface } from "#/ilos/common/index.ts";

// Valeurs de configuration lues à l'import, jamais utilisées pour se connecter.
process.env.APP_POSTGRES_URL ??= "postgres://";
process.env.APP_REDIS_URL ??= "redis://";
const { honorRoute } = await import("./honorRoute.ts");

type Call = [string, unknown, ContextType];

async function post(run: () => Promise<unknown>, body?: string) {
  const calls: Call[] = [];
  const kernel = {
    call: (...args: Call) => {
      calls.push(args);
      return run();
    },
  } as unknown as KernelInterface;
  const app = express();
  app.use(bodyParser.json());
  app.post("/honor", honorRoute(kernel));
  const server = app.listen(0);
  await new Promise((resolve) => server.once("listening", resolve));
  const { port } = server.address() as { port: number };
  try {
    const res = await fetch(`http://127.0.0.1:${port}/honor`, {
      method: "POST",
      headers: body === undefined ? {} : { "Content-Type": "application/json" },
      body,
    });
    return { status: res.status, text: await res.text(), calls };
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

describe("POST /honor", () => {
  it("201 {saved:true} quand l'enregistrement réussit", async () => {
    const r = await post(() => Promise.resolve(), JSON.stringify({ type: "public", employer: "", extra: 1 }));
    assert.deepStrictEqual([r.status, r.text], [201, '{"saved":true}']);
    const [method, params, context] = r.calls[0];
    assert.strictEqual(method, "honor:save");
    assert.deepStrictEqual(params, { type: "public", employer: "" });
    assert.deepStrictEqual(context.call?.user?.permissions, ["common.honor.save"]);
  });

  it("400 si la validation échoue", async () => {
    const r = await post(() => Promise.reject(new InvalidParamsException(["/type: must be equal to one of the allowed values"])), '{"type":"x"}');
    assert.strictEqual(r.status, 400);
    assert.deepStrictEqual(JSON.parse(r.text).error.code, -32602);
  });

  it("403 si la permission manque", async () => {
    const r = await post(() => Promise.reject(new ForbiddenException()), '{"type":"public"}');
    assert.strictEqual(r.status, 403);
  });

  it("sans corps JSON : transmis à la validation, pas d'erreur interne", async () => {
    const r = await post(() => Promise.reject(new InvalidParamsException("bad")));
    assert.strictEqual(r.status, 400);
    assert.deepStrictEqual(r.calls[0][1], { type: undefined, employer: undefined });
  });
});
