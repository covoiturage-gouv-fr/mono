import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ConflictException, NotFoundException } from "#/ilos/common/index.ts";
import { assertRejects } from "#/lib/test/assert.ts";
import {
  classify,
  Pacer,
  replay,
  type ReplayTarget,
  type SourceRequest,
  toCancel,
  toPatch,
  toRegister,
} from "./replay.ts";

const base = {
  operator_id: 4,
  operator_journey_id: "oj-1",
  api_version: "3.2",
  cancel_code: null,
  cancel_message: null,
};
const create: SourceRequest = {
  ...base,
  _id: 1,
  created_at: "2026-12-13T09:15:42.123456+00:00",
  payload: {
    operator_id: 999,
    operator_journey_id: "oj-1",
    start_datetime: "2026-12-13T07:00:00.000Z",
    end_datetime: "2026-12-13T07:30:00.000Z",
    distance: 5000,
  },
};
const patch: SourceRequest = {
  ...base,
  _id: 2,
  created_at: "2026-12-13T10:00:00+00:00",
  payload: { distance: 6000, end_datetime: "2026-12-13T07:40:00.000Z" },
};
const cancel: SourceRequest = {
  ...base,
  _id: 3,
  created_at: "2026-12-13T11:00:00+00:00",
  payload: null,
  cancel_code: "OPERATOR",
  cancel_message: "annulé",
};

describe("classify", () => {
  it("création, mise à jour, annulation", () => {
    assert.deepStrictEqual([create, patch, cancel].map(classify), ["create", "patch", "cancel"]);
  });
});

describe("conversion vers les requêtes du service", () => {
  it("création : opérateur et version de la ligne, dates en Date", () => {
    const r = toRegister(create);
    assert.deepStrictEqual(r.operator_id, 4);
    assert.deepStrictEqual(r.api_version, "3.2");
    assert.deepStrictEqual(r.start_datetime, new Date("2026-12-13T07:00:00.000Z"));
    assert.deepStrictEqual(r.end_datetime, new Date("2026-12-13T07:30:00.000Z"));
    assert.deepStrictEqual(r.distance, 5000);
  });
  it("mise à jour : champs modifiés seulement", () => {
    assert.deepStrictEqual(toPatch(patch), {
      operator_id: 4,
      operator_journey_id: "oj-1",
      api_version: "3.2",
      distance: 6000,
      end_datetime: new Date("2026-12-13T07:40:00.000Z"),
    });
  });
  it("annulation : code et message", () => {
    assert.deepStrictEqual(toCancel(cancel), {
      operator_id: 4,
      operator_journey_id: "oj-1",
      api_version: "3.2",
      cancel_code: "OPERATOR",
      cancel_message: "annulé",
    });
  });
});

type Call = [string, string, string];

function target(opts: { replayed?: number[]; fail?: Record<number, Error>; terms?: number[] } = {}) {
  const calls: Call[] = [];
  const t: ReplayTarget = {
    alreadyReplayed: (r) => Promise.resolve(opts.replayed?.includes(r._id) ?? false),
    create: (req, at) => {
      calls.push(["create", req.operator_journey_id, at]);
      const id = [create, patch, cancel].find((r) => r.created_at === at)?._id ?? 0;
      if (opts.fail?.[id]) return Promise.reject(opts.fail[id]);
      return Promise.resolve(opts.terms?.includes(id) ? ["expired"] : []);
    },
    patch: (req, at) => {
      calls.push(["patch", req.operator_journey_id, at]);
      return opts.fail?.[2] ? Promise.reject(opts.fail[2]) : Promise.resolve();
    },
    cancel: (req, at) => {
      calls.push(["cancel", req.operator_journey_id, at]);
      return opts.fail?.[3] ? Promise.reject(opts.fail[3]) : Promise.resolve();
    },
  };
  return { t, calls };
}

function source(rows: SourceRequest[]) {
  const seen: unknown[] = [];
  return {
    seen,
    fetch: (p: { after?: { created_at: string; _id: number }; limit: number }) => {
      seen.push(p.after);
      const start = p.after ? rows.findIndex((r) => r._id === p.after!._id) + 1 : 0;
      return Promise.resolve(rows.slice(start, start + p.limit));
    },
  };
}

describe("replay", () => {
  it("rejoue dans l'ordre, par lots, avec la date de réception d'origine", async () => {
    const { t, calls } = target();
    const src = source([create, patch, cancel]);
    const counters = await replay(src, t, { from: "2026-12-12T00:00:00.000Z", batchSize: 2 });
    assert.deepStrictEqual(calls, [
      ["create", "oj-1", create.created_at],
      ["patch", "oj-1", patch.created_at],
      ["cancel", "oj-1", cancel.created_at],
    ]);
    // second lot incomplet : fin sans requête supplémentaire
    assert.deepStrictEqual(src.seen, [undefined, { created_at: patch.created_at, _id: 2 }]);
    assert.deepStrictEqual(counters, {
      read: 3,
      created: 1,
      patched: 1,
      canceled: 1,
      terms_violation: 0,
      already_replayed: 0,
      duplicate: 0,
      rejected: {},
    });
  });

  it("reprise : les lignes déjà rejouées sont sautées, un 409 est compté", async () => {
    const { t, calls } = target({ replayed: [2], fail: { 1: new ConflictException("dup") } });
    const counters = await replay(source([create, patch, cancel]), t, { from: "x", batchSize: 10 });
    assert.deepStrictEqual(calls.map((c) => c[0]), ["create", "cancel"]);
    assert.deepStrictEqual([counters.duplicate, counters.already_replayed, counters.canceled], [1, 1, 1]);
  });

  it("compte les violations des CGU et les rejets métier par code", async () => {
    const { t } = target({ terms: [1], fail: { 2: new ConflictException("canceled"), 3: new NotFoundException() } });
    const counters = await replay(source([create, patch, cancel]), t, { from: "x", batchSize: 10 });
    assert.deepStrictEqual(counters.terms_violation, 1);
    assert.deepStrictEqual(counters.created, 1);
    assert.deepStrictEqual(counters.rejected, { "patch:ConflictException": 1, "cancel:NotFoundException": 1 });
  });

  it("une erreur technique arrête le rejeu (reprise possible)", async () => {
    const { t } = target({ fail: { 2: new Error("connection terminated") } });
    await assertRejects(
      () => replay(source([create, patch, cancel]), t, { from: "x", batchSize: 10 }),
      Error,
      "terminated",
    );
  });

  it("dry-run : aucune écriture", async () => {
    const { t, calls } = target({ replayed: [1] });
    const counters = await replay(source([create, patch, cancel]), t, { from: "x", batchSize: 10, dryRun: true });
    assert.deepStrictEqual(calls, []);
    assert.deepStrictEqual(
      [counters.read, counters.already_replayed, counters.created, counters.patched, counters.canceled],
      [3, 1, 0, 1, 1],
    );
  });
});

describe("Pacer", () => {
  it("espace les appels selon le débit demandé", async () => {
    let now = 0;
    const waits: number[] = [];
    const pacer = new Pacer(4, () => now, (ms) => {
      waits.push(ms);
      now += ms;
      return Promise.resolve();
    });
    for (let i = 0; i < 4; i++) await pacer.wait();
    assert.deepStrictEqual(waits, [250, 250, 250]);
  });
  it("sans débit : pas d'attente", async () => {
    const pacer = new Pacer(undefined, () => 0, () => Promise.reject(new Error("no wait")));
    await pacer.wait();
    await pacer.wait();
  });
});
