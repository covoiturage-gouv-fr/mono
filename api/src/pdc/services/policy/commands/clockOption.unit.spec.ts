import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { subDaysTz, today } from "../helpers/index.ts";
import { ApplyCommand } from "./ApplyCommand.ts";
import { FinalizeCommand } from "./FinalizeCommand.ts";

const base = { campaigns: [], tz: "Europe/Paris", override: false, dryRun: false, resync: false, clear: false };

function applyHarness() {
  const seen: { statusesAt: unknown[]; range: Date[][]; params: Record<string, unknown>[] } = {
    statusesAt: [],
    range: [],
    params: [],
  };
  const policies = {
    updateAllCampaignStatuses: (...args: unknown[]) => {
      seen.statusesAt.push(args[0]);
      return Promise.resolve();
    },
  };
  const campaigns = {
    findApplicableByRange: (from: Date, to: Date) => {
      seen.range.push([from, to]);
      return Promise.resolve([7]);
    },
  };
  const kernel = {
    call: (_s: string, params: Record<string, unknown>) => {
      seen.params.push(params);
      return Promise.resolve();
    },
  };
  return { seen, cmd: new ApplyCommand(kernel as never, policies as never, campaigns as never, {} as never) };
}

describe("campaign:apply --now", () => {
  it("remplace l'horloge : fenêtre par défaut et statut des campagnes", async () => {
    const { seen, cmd } = applyHarness();
    await cmd.call({ ...base, now: "2026-12-20T03:00:00Z" } as never);

    const now = new Date("2026-12-20T03:00:00Z");
    assert.deepStrictEqual(seen.statusesAt, [now]);
    assert.deepStrictEqual(seen.range, [[subDaysTz(today("Europe/Paris", now), 7), today("Europe/Paris", now)]]);
    assert.deepStrictEqual(seen.params[0].from, subDaysTz(today("Europe/Paris", now), 7).toISOString());
    assert.deepStrictEqual(seen.params[0].to, today("Europe/Paris", now).toISOString());
  });

  it("sans --now : horloge système, statut au CURRENT_TIMESTAMP de la base", async () => {
    const { seen, cmd } = applyHarness();
    await cmd.call({ ...base } as never);
    assert.deepStrictEqual(seen.statusesAt, [undefined]);
    assert.deepStrictEqual(seen.range, [[subDaysTz(today("Europe/Paris"), 7), today("Europe/Paris")]]);
  });

  it("--from et --to explicites priment", async () => {
    const { seen, cmd } = applyHarness();
    await cmd.call({ ...base, now: "2026-12-20T03:00:00Z", from: "2026-12-01", to: "2026-12-02" } as never);
    assert.deepStrictEqual(seen.params[0].from, "2026-11-30T23:00:00.000Z");
    assert.deepStrictEqual(seen.params[0].to, "2026-12-01T23:00:00.000Z");
  });

  it("--now illisible : la commande échoue", async () => {
    const { cmd } = applyHarness();
    await assertRejects(() => cmd.call({ ...base, now: "bientôt" } as never), Error, "bientôt");
  });
});

describe("campaign:finalize --now", () => {
  function harness() {
    const params: Record<string, unknown>[] = [];
    const kernel = {
      call: (_s: string, p: Record<string, unknown>) => {
        params.push(p);
        return Promise.resolve();
      },
    };
    return { params, cmd: new FinalizeCommand(kernel as never) };
  }

  it("transmet l'horloge à l'action", async () => {
    const { params, cmd } = harness();
    await cmd.call({ ...base, now: "2026-12-20T03:00:00Z" } as never);
    assert.deepStrictEqual(params[0].now, "2026-12-20T03:00:00.000Z");
  });

  it("sans --now : rien de transmis", async () => {
    const { params, cmd } = harness();
    await cmd.call({ ...base } as never);
    assert.deepStrictEqual("now" in params[0], false);
  });

  it("--now illisible : la commande échoue", async () => {
    const { cmd } = harness();
    await assertRejects(() => cmd.call({ ...base, now: "bientôt" } as never), Error, "bientôt");
  });
});
