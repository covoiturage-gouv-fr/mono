import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { env } from "../../lib/config.ts";

const baseUrl = env("APIE2E_API_URL", "http://localhost:8080");

describe("Compteur d'attestations (/honor)", () => {
  it("POST /honor : 201, corps inchangé, sans en-tête Location", async () => {
    const response = await fetch(new URL("/honor", baseUrl), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ type: "public", employer: "" }),
    });

    assert.strictEqual(response.status, 201);
    assert.strictEqual(await response.text(), '{"saved":true}');
    assert.strictEqual(response.headers.get("location"), null);
  });

  it("POST /honor : 400 si le type est inconnu, rien n'est compté", async () => {
    const response = await fetch(new URL("/honor", baseUrl), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ type: "x" }),
    });
    assert.strictEqual(response.status, 400);
    assert.strictEqual(((await response.json()) as { error: { code: number } }).error.code, -32602);
  });

  it("GET /honor/stats n'existe plus", async () => {
    const response = await fetch(new URL("/honor/stats", baseUrl));
    await response.body?.cancel();
    assert.strictEqual(response.status, 404);
  });
});
