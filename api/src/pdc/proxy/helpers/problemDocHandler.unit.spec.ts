import assert from "node:assert/strict";
import { describe, it } from "node:test";
import express from "dep:express";
import { problemDocHandler } from "./problemDocHandler.ts";

async function get(path: string, served = ["3.4.0", "3.5.0", "3.6.0"]) {
  const app = express();
  app.get("/:api_version/problems/:slug", problemDocHandler(served));
  app.use((_req, res) => res.status(404).end("unknown"));
  const server = app.listen(0);
  try {
    const { port } = server.address() as { port: number };
    const res = await fetch(`http://127.0.0.1:${port}${path}`);
    return {
      status: res.status,
      cache: res.headers.get("cache-control"),
      type: res.headers.get("content-type"),
      body: await res.text(),
    };
  } finally {
    await new Promise((resolve) => {
      server.close(resolve);
      server.closeAllConnections();
    });
  }
}

describe("problemDocHandler", () => {
  it("200 JSON mis en cache 24 h", async () => {
    const r = await get("/v3.5/problems/validation-error");
    assert.deepStrictEqual(r.status, 200);
    assert.deepStrictEqual(r.cache, "public, max-age=86400");
    assert.deepStrictEqual(Object.keys(JSON.parse(r.body)), [
      "type",
      "title",
      "status",
      "description",
      "action",
      "documentation",
    ]);
  });

  it("v3.4 et versions non servies : route inconnue", async () => {
    assert.deepStrictEqual((await get("/v3.4/problems/validation-error")).body, "unknown");
    assert.deepStrictEqual((await get("/v3.7/problems/validation-error")).body, "unknown");
    assert.deepStrictEqual((await get("/v3.5/problems/validation-error", ["3.4.0"])).body, "unknown");
  });

  it("slug inconnu ou hors version : 404 problem+json", async () => {
    for (const path of ["/v3.5/problems/nope", "/v3.5/problems/quota-reached"]) {
      const r = await get(path);
      assert.deepStrictEqual(r.status, 404);
      assert.deepStrictEqual(r.type?.startsWith("application/problem+json"), true);
    }
    assert.deepStrictEqual((await get("/v3.6/problems/quota-reached")).status, 200);
  });
});
