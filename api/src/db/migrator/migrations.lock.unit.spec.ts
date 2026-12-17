import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, it } from "node:test";
import { BASELINE, migrateSQL, MIGRATION_LOCK_KEY } from "./migrations.ts";

// Faux client pg : journalise les requêtes de toutes les connexions, dans l'ordre.
function fakeClients(failOn?: string) {
  const log: string[] = [];
  let n = 0;
  const factory = () => {
    const id = n++;
    return {
      connect: async () => {},
      end: async () => {},
      query: async (text: string) => {
        log.push(`${id}:${text.trim().split(/\s+/).slice(0, 3).join(" ")}`);
        if (failOn && text.includes(failOn)) throw new Error("boom");
        return { rows: [] };
      },
    };
  };
  return { log, factory };
}

describe("migrateSQL : verrou consultatif", () => {
  let dir: string;
  before(async () => {
    dir = await mkdtemp(join(tmpdir(), "mig-"));
    await writeFile(join(dir, `${BASELINE.slice(1)}.sql`), "SELECT 'baseline'");
  });
  after(() => rm(dir, { recursive: true }));

  it("pose le verrou avant de lire les migrations et le relâche à la fin", async () => {
    const { log, factory } = fakeClients();
    await migrateSQL("postgres://x@localhost/x?sslmode=require", dir, false, factory as never);
    assert.equal(log[0], "0:SELECT pg_advisory_lock($1)");
    assert.equal(log.at(-1), "0:SELECT pg_advisory_unlock($1)");
    assert.ok(log.includes("1:SELECT 'baseline'"));
    assert.ok(Number.isSafeInteger(MIGRATION_LOCK_KEY));
  });

  it("relâche le verrou même si une migration échoue", async () => {
    const { log, factory } = fakeClients("'baseline'");
    await assert.rejects(migrateSQL("postgres://x@localhost/x?sslmode=require", dir, false, factory as never), /boom/);
    assert.equal(log.at(-1), "0:SELECT pg_advisory_unlock($1)");
  });
});
