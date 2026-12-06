import { assertEquals, assertRejects } from "dep:assert";
import { afterEach, beforeEach, describe, it } from "dep:testing-bdd";
import { ServiceUnavailableException } from "@/ilos/common/index.ts";
import { DatalakeClient } from "./DatalakeClient.ts";

const KEY = "secret-key";
const config = {
  get: (k: string, d?: unknown) => ({ "datalake.url": "http://dl.local:8000/", "datalake.key": KEY }[k] ?? d),
};

describe("DatalakeClient", () => {
  const originalFetch = globalThis.fetch;
  let calls: { url: string; init: RequestInit }[];
  const client = new DatalakeClient(config as never);
  client.init();

  function stub(body: unknown, status = 200) {
    globalThis.fetch = ((url: string, init: RequestInit) => {
      calls.push({ url, init });
      return Promise.resolve(new Response(JSON.stringify(body), { status }));
    }) as unknown as typeof fetch;
  }

  beforeEach(() => {
    calls = [];
  });
  afterEach(() => {
    globalThis.fetch = originalFetch;
  });

  it("by-day : URL sans double slash, query et Bearer", async () => {
    stub([]);
    await client.getByDay(7, { from: "2026-09-30", to: "2026-11-30", operatorId: 9 });

    const url = new URL(calls[0].url);
    assertEquals(url.origin + url.pathname, "http://dl.local:8000/internal/v1/partners/campaigns/7/by-day");
    assertEquals(url.searchParams.get("from"), "2026-09-30");
    assertEquals(url.searchParams.get("to"), "2026-11-30");
    assertEquals(url.searchParams.get("operator_id"), "9");
    assertEquals((calls[0].init.headers as Record<string, string>).Authorization, `Bearer ${KEY}`);
    assertEquals(calls[0].init.signal instanceof AbortSignal, true);
  });

  it("by-month : sans paramètre, pas de query", async () => {
    stub([]);
    await client.getByMonth(7, {});
    assertEquals(calls[0].url, "http://dl.local:8000/internal/v1/partners/campaigns/7/by-month");
  });

  it("by-month : year et operator_id", async () => {
    stub([]);
    await client.getByMonth(7, { year: 2026, operatorId: 3 });
    assertEquals(new URL(calls[0].url).search, "?year=2026&operator_id=3");
  });

  it("renvoie le JSON de la réponse", async () => {
    const rows = [{ year: 2026, month: 10, operator_id: 1, journeys: 1, incented_journeys: 1, incentive_amount: 5 }];
    stub(rows);
    assertEquals(await client.getByMonth(7, {}), rows);
  });

  const missing = [["URL", { "datalake.url": "", "datalake.key": KEY }], ["clé", {
    "datalake.url": "http://dl.local",
    "datalake.key": "",
  }]] as const;
  for (const [name, values] of missing) {
    it(`${name} absente : 503 sans appel réseau`, async () => {
      stub([]);
      const unset = new DatalakeClient(
        { get: (k: string, d?: unknown) => (values as Record<string, string>)[k] ?? d } as never,
      );
      unset.init();
      const err = await assertRejects(() => unset.getByMonth(7, {}), ServiceUnavailableException);
      assertEquals(err.httpCode, 503);
      assertEquals(calls.length, 0);
    });
  }

  for (const status of [401, 422, 500, 502]) {
    it(`${status} donne un 503 sans fuite de la clé`, async () => {
      stub({ detail: `Bearer ${KEY}` }, status);
      const err = await assertRejects(() => client.getByMonth(7, {}), ServiceUnavailableException);
      assertEquals(err.httpCode, 503);
      assertEquals(String(err.message).includes(KEY), false);
    });
  }

  const failures = [
    ["timeout", new DOMException("timeout", "TimeoutError")],
    ["réseau", new TypeError(`fail ${KEY}`)],
  ] as const;
  for (const [name, error] of failures) {
    it(`erreur ${name} donne un 503 sans fuite de la clé`, async () => {
      globalThis.fetch = (() => Promise.reject(error)) as unknown as typeof fetch;
      const err = await assertRejects(() => client.getByMonth(7, {}), ServiceUnavailableException);
      assertEquals(err.httpCode, 503);
      assertEquals(String(err.message).includes(KEY), false);
    });
  }
});
