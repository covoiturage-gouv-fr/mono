import assert from "node:assert/strict";
import { describe, it, mock } from "node:test";
import { logger } from "#/lib/logger/index.ts";
import { assertRejects } from "#/lib/test/assert.ts";
import type {
  BatchResult,
  UserPersonalDataRepository,
  VersionCounts,
} from "../providers/UserPersonalDataRepository.ts";
import { ReencryptUsersCommand } from "./ReencryptUsersCommand.ts";

// Dépôt simulé : un identifiant par ligne, une version par ligne, `bad` = lignes illisibles.
function fakeRepository(
  { current, rows, legacy = [], bad = [] }: {
    current: number;
    rows: Record<number, number>;
    legacy?: number[];
    bad?: number[];
  },
) {
  const state = {
    rows: { ...rows },
    legacy: [...legacy],
    cleared: 0,
    clearedIds: new Set<number>(),
    calls: [] as string[],
  };
  const counts = (): VersionCounts => {
    const out: VersionCounts = {};
    for (const v of Object.values(state.rows)) out[v] = (out[v] ?? 0) + 1;
    return out;
  };
  const repository = {
    currentVersion: current,
    countByVersion: async () => counts(),
    countLegacyToCopy: async () => state.legacy.length,
    countOutdated: async () => Object.values(state.rows).filter((v) => v !== current).length,
    copyLegacyBatch: async (after: number, batch: number): Promise<BatchResult> => {
      state.calls.push("copy");
      const ids = state.legacy.filter((id) => id > after).slice(0, batch);
      for (const id of ids) state.rows[id] = current;
      state.legacy = state.legacy.filter((id) => !ids.includes(id));
      return { scanned: ids.length, done: ids.length, failed: [], last: ids.at(-1) ?? null };
    },
    reencryptBatch: async (after: number, batch: number): Promise<BatchResult> => {
      state.calls.push("reencrypt");
      const ids = Object.keys(state.rows).map(Number).filter((id) => state.rows[id] !== current && id > after).sort(
        (a, b) => a - b,
      ).slice(0, batch);
      const failed = ids.filter((id) => bad.includes(id));
      for (const id of ids) if (!failed.includes(id)) state.rows[id] = current;
      return { scanned: ids.length, done: ids.length - failed.length, failed, last: ids.at(-1) ?? null };
    },
    clearLegacyBatch: async (after: number, batch: number): Promise<BatchResult> => {
      state.calls.push("clear");
      const ids = Object.keys(state.rows).map(Number).filter((id) => id > after && !state.clearedIds.has(id)).sort((
        a,
        b,
      ) => a - b).slice(0, batch);
      ids.forEach((id) => state.clearedIds.add(id));
      state.cleared += ids.length;
      return { scanned: ids.length, done: ids.length, failed: [], last: ids.at(-1) ?? null };
    },
    countLegacyLeft: async () => 0,
  } as unknown as UserPersonalDataRepository;
  return { repository, state };
}

const run = (repository: UserPersonalDataRepository, options: { batch?: string; dryRun?: boolean } = {}) =>
  new ReencryptUsersCommand(repository).call({ batch: "2", dryRun: false, ...options });

describe("ReencryptUsersCommand", () => {
  it("v1 -> v2 : copie les comptes hérités, rechiffre par lots, vide les colonnes d'origine, rend les comptes", async (t) => {
    const lines: string[] = [];
    mock.method(logger, "info", (m: unknown) => lines.push(String(m)));
    t.after(() => mock.restoreAll());
    const { repository, state } = fakeRepository({
      current: 2,
      rows: { 1: 1, 2: 1, 3: 1, 4: 1, 5: 2 },
      legacy: [6, 7, 8],
    });

    const out = await run(repository);

    assert.deepEqual(state.rows, { 1: 2, 2: 2, 3: 2, 4: 2, 5: 2, 6: 2, 7: 2, 8: 2 });
    assert.equal(state.cleared, 8);
    assert.match(out, /before_v1=4 before_v2=1/);
    assert.match(out, /after_v2=8/);
    assert.doesNotMatch(out, /after_v1/);
    const audit = lines.find((l) => l.startsWith("[audit] auth:reencrypt_users"));
    assert.ok(audit, lines.join("\n"));
    assert.doesNotMatch(audit, /@/);
  });

  it("idempotent : une seconde exécution ne change rien", async () => {
    const { repository, state } = fakeRepository({ current: 2, rows: { 1: 2, 2: 2 } });
    state.cleared = 2;
    state.clearedIds = new Set([1, 2]);
    const out = await run(repository);
    assert.match(out, /reencrypted=0/);
    assert.match(out, /copied=0/);
  });

  it("version courante 1 : ne vide jamais les colonnes d'origine", async () => {
    const { repository, state } = fakeRepository({ current: 1, rows: { 1: 1 }, legacy: [2] });
    await run(repository);
    assert.equal(state.rows[2], 1);
    assert.ok(!state.calls.includes("clear"));
  });

  it("refuse une version d'écriture inférieure à une version stockée, sans rien écrire", async () => {
    for (const [current, rows] of [[1, { 1: 2, 2: 1 }], [2, { 1: 3, 2: 2 }]] as const) {
      const { repository, state } = fakeRepository({ current, rows: { ...rows }, legacy: [9] });
      await assertRejects(() => run(repository), Error, "inférieure");
      assert.deepEqual(state.calls, []);
      assert.deepEqual(state.rows, { ...rows });
    }
  });

  it("ligne illisible : comptée, les autres sont traitées, sortie en erreur, sans boucle infinie", async (t) => {
    const lines: string[] = [];
    mock.method(logger, "error", (m: unknown) => lines.push(String(m)));
    t.after(() => mock.restoreAll());
    const { repository, state } = fakeRepository({ current: 2, rows: { 1: 1, 2: 1, 3: 1 }, bad: [2] });

    await assertRejects(() => run(repository, { batch: "1" }), Error, "failed=1");

    assert.deepEqual(state.rows, { 1: 2, 2: 1, 3: 2 });
    assert.ok(lines.some((l) => /user_id=2/.test(l)), lines.join("\n"));
    assert.ok(lines.every((l) => !/@/.test(l)));
  });

  it("dry-run : ne fait que compter", async () => {
    const { repository, state } = fakeRepository({ current: 2, rows: { 1: 1 }, legacy: [2] });
    const out = await run(repository, { dryRun: true });
    assert.deepEqual(state.calls, []);
    assert.match(out, /dry_run=true/);
    assert.match(out, /to_copy=1/);
    assert.match(out, /to_reencrypt=1/);
  });

  it("valide --batch", async () => {
    const { repository } = fakeRepository({ current: 2, rows: {} });
    for (const batch of ["0", "-1", "x", "1.5", "100001"]) {
      await assertRejects(() => run(repository, { batch }), Error, "--batch");
    }
  });
});
