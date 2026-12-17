import assert from "node:assert/strict";
import { afterEach, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { type Stub, stub } from "#/lib/test/mock.ts";
import { NotFoundException, ServiceUnavailableException, UnexpectedException } from "#/ilos/common/index.ts";
import { Extensions } from "#/ilos/core/index.ts";

import { CompanyDataSourceProvider } from "./CompanyDataSourceProvider.ts";

const provider = (token = "key", timeout = 50) =>
  new CompanyDataSourceProvider(
    new Extensions.ConfigStore({ dataSource: { url: "https://insee.test", token, timeout } }),
  );

describe("CompanyDataSourceProvider (fetch simulé)", () => {
  let fetchStub: Stub | undefined;
  afterEach(() => fetchStub?.restore());

  it("échoue vite en 503 quand l'API ne répond pas", async () => {
    fetchStub = stub(globalThis, "fetch", (_i, init) =>
      new Promise<Response>((_res, rej) => {
        init?.signal?.addEventListener("abort", () => rej(init.signal?.reason));
      }));
    const start = Date.now();
    await assertRejects(() => provider().find("20003038500013"), ServiceUnavailableException);
    assert.deepStrictEqual(Date.now() - start < 1000, true);
  });

  it("échoue explicitement sans clé d'API, sans appel réseau", async () => {
    fetchStub = stub(globalThis, "fetch", () => Promise.reject(new Error("unexpected call")));
    await assertRejects(() => provider("").find("20003038500013"), UnexpectedException);
    assert.deepStrictEqual(fetchStub.calls.length, 0);
  });

  for (const status of [401, 429, 500, 502]) {
    it(`${status} amont -> ServiceUnavailableException sans détail amont`, async () => {
      fetchStub = stub(globalThis, "fetch", () => Promise.resolve(new Response("{}", { status })));
      const err = await assertRejects(() => provider().find("20003038500013"), ServiceUnavailableException);
      assert.deepStrictEqual(err.rpcError?.data, undefined);
      assert.deepStrictEqual(err.message.includes(String(status)), false);
    });
  }

  it("message amont d'une réponse 200 : 404 au message fixe", async () => {
    fetchStub = stub(globalThis, "fetch", () => Promise.resolve(Response.json({ message: "upstream detail" })));
    const err = await assertRejects(() => provider().find("20003038500013"), NotFoundException);
    assert.deepStrictEqual(JSON.stringify(err.rpcError).includes("upstream"), false);
    assert.deepStrictEqual(JSON.stringify(err.rpcError).includes("20003038500013"), false);
    assert.deepStrictEqual(err.rpcError?.data, "Entreprise introuvable");
  });

  it("404 -> NotFoundException", async () => {
    fetchStub = stub(globalThis, "fetch", () => Promise.resolve(new Response("{}", { status: 404 })));
    await assertRejects(() => provider().find("20003038500013"), NotFoundException);
  });
});
