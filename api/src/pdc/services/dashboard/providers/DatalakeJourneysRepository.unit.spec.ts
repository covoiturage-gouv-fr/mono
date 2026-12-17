import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { ForbiddenException, NotFoundException } from "#/ilos/common/index.ts";
import { DatalakeClient } from "./DatalakeClient.ts";
import { DatalakeJourneysRepository } from "./DatalakeJourneysRepository.ts";

const config = {
  get: (k: string, d?: unknown) => ({ "datalake.url": "http://dl.local:8000/", "datalake.key": "secret" }[k] ?? d),
};

function client() {
  const c = new DatalakeClient(config as never);
  c.init();
  return c;
}

const dayRows = [
  { start_date: "2026-11-02", operator_id: 2, journeys: 3, incented_journeys: 2, incentive_amount: 100 },
  { start_date: "2026-11-01", operator_id: 2, journeys: 1, incented_journeys: 1, incentive_amount: 50 },
  { start_date: "2026-11-01", operator_id: 1, journeys: 4, incented_journeys: 0, incentive_amount: 0 },
];
const monthRows = [
  { year: 2026, month: 10, operator_id: 1, journeys: 4, incented_journeys: 1, incentive_amount: 10 },
  { year: 2026, month: 10, operator_id: 2, journeys: 6, incented_journeys: 2, incentive_amount: 20 },
  { year: 2026, month: 9, operator_id: 1, journeys: 1, incented_journeys: 1, incentive_amount: 5 },
];

describe("DatalakeJourneysRepository", () => {
  const originalFetch = globalThis.fetch;
  let calls: { url: string; init: RequestInit }[];
  let queries: string[];
  let policyFound: boolean;

  const pg = {
    getClient: () => ({
      query: (q: { text: string; values: unknown[] }) => {
        queries.push(q.text);
        if (q.text.includes("policy.policies")) return Promise.resolve({ rows: policyFound ? [{ one: 1 }] : [] });
        return Promise.resolve({ rows: [{ _id: 1, name: "Op A" }, { _id: 2, name: "Op B" }] });
      },
    }),
  };

  function stub(body: unknown, status = 200) {
    globalThis.fetch = ((url: string, init: RequestInit) => {
      calls.push({ url, init });
      return Promise.resolve(new Response(JSON.stringify(body), { status }));
    }) as unknown as typeof fetch;
  }

  const repo = () => new DatalakeJourneysRepository(pg as never, client());

  beforeEach(() => {
    calls = [];
    queries = [];
    policyFound = true;
  });
  afterEach(() => {
    globalThis.fetch = originalFetch;
  });

  it("construit URL, query et en-tête Authorization (fenêtre de 2 mois)", async () => {
    stub([]);
    await repo().getIncentiveByDay({ campaign_id: 7, date: new Date("2026-11-30T12:00:00Z"), role: "registry.admin" });

    const url = new URL(calls[0].url);
    assert.deepStrictEqual(url.origin + url.pathname, "http://dl.local:8000/internal/v1/partners/campaigns/7/by-day");
    assert.deepStrictEqual(url.searchParams.get("from"), "2026-09-30");
    assert.deepStrictEqual(url.searchParams.get("to"), "2026-11-30");
    assert.deepStrictEqual(url.searchParams.has("operator_id"), false);
    assert.deepStrictEqual((calls[0].init.headers as Record<string, string>).Authorization, "Bearer secret");
    assert.deepStrictEqual(calls[0].init.signal instanceof AbortSignal, true);
  });

  it("impose operator_id depuis le périmètre de l'appelant", async () => {
    stub([]);
    await repo().getIncentiveByMonth({ campaign_id: 7, year: 2026, operator_id: 9 });

    const url = new URL(calls[0].url);
    assert.deepStrictEqual(url.pathname, "/internal/v1/partners/campaigns/7/by-month");
    assert.deepStrictEqual(url.searchParams.get("year"), "2026");
    assert.deepStrictEqual(url.searchParams.get("operator_id"), "9");
  });

  it("refuse une campagne hors territoire sans appeler le datalake", async () => {
    policyFound = false;
    stub([]);
    await assertRejects(() => repo().getOperatorsByMonth({ campaign_id: 7, territory_id: 3 }), NotFoundException);
    assert.deepStrictEqual(calls.length, 0);
  });

  it("refuse un compte partenaire sans périmètre, sans appeler le datalake", async () => {
    stub([]);
    await assertRejects(
      () => repo().getOperatorsByMonth({ campaign_id: 7, role: "territory.admin" }),
      ForbiddenException,
    );
    assert.deepStrictEqual(calls.length, 0);
  });

  it("agrège les opérateurs par jour pour incentive/day", async () => {
    stub(dayRows);
    const res = await repo().getIncentiveByDay({ campaign_id: 7, role: "registry.admin" });
    assert.deepStrictEqual(res, [
      { start_date: "2026-11-01", campaign_id: 7, journeys: 5, incented_journeys: 1, incentive_amount: 50 },
      { start_date: "2026-11-02", campaign_id: 7, journeys: 3, incented_journeys: 2, incentive_amount: 100 },
    ]);
  });

  it("agrège les opérateurs par mois pour incentive/month", async () => {
    stub(monthRows);
    const res = await repo().getIncentiveByMonth({ campaign_id: 7, role: "registry.admin" });
    assert.deepStrictEqual(res, [
      { year: 2026, month: 9, campaign_id: 7, journeys: 1, incented_journeys: 1, incentive_amount: 5 },
      { year: 2026, month: 10, campaign_id: 7, journeys: 10, incented_journeys: 3, incentive_amount: 30 },
    ]);
  });

  it("joint operator_name en une requête et garde le tri (operators/day)", async () => {
    stub(dayRows);
    const res = await repo().getOperatorsByDay({ campaign_id: 7, role: "registry.admin" });
    assert.deepStrictEqual(
      res.map((r) => [r.start_date, r.operator_id, r.operator_name]),
      [
        ["2026-11-01", 1, "Op A"],
        ["2026-11-01", 2, "Op B"],
        ["2026-11-02", 2, "Op B"],
      ],
    );
    assert.deepStrictEqual(res[0].campaign_id, 7);
    assert.deepStrictEqual(queries.filter((q) => q.includes("operator.operators")).length, 1);
    assert.deepStrictEqual(queries.some((q) => q.includes("ANY(")), true);
  });

  it("operators/month : noms joints, tri année/mois/opérateur", async () => {
    stub(monthRows);
    const res = await repo().getOperatorsByMonth({ campaign_id: 7, role: "registry.admin" });
    assert.deepStrictEqual(res.map((r) => [r.year, r.month, r.operator_id, r.operator_name]), [
      [2026, 9, 1, "Op A"],
      [2026, 10, 1, "Op A"],
      [2026, 10, 2, "Op B"],
    ]);
  });
});
