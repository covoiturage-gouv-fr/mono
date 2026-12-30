import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { ApplyCommand } from "./ApplyCommand.ts";
import { FinalizeCommand } from "./FinalizeCommand.ts";

// La CLI sort en 1 quand la commande lève (runAndExit).
const base = { campaigns: [], tz: "Europe/Paris", override: false, dryRun: false, resync: false, clear: false };

describe("campaign:apply : erreurs", () => {
  function harness({ list = [], failing = [], statusError }: {
    list?: number[] | Error;
    failing?: number[];
    statusError?: Error;
  } = {}) {
    const applied: number[] = [];
    const kernel = {
      call: async (_s: string, { policy_id }: { policy_id: number }) => {
        applied.push(policy_id);
        if (failing.includes(policy_id)) throw new Error("boom");
      },
    };
    const policies = {
      updateAllCampaignStatuses: async () => {
        if (statusError) throw statusError;
      },
    };
    const campaigns = {
      findApplicableByRange: async () => {
        if (list instanceof Error) throw list;
        return list;
      },
    };
    return { applied, cmd: new ApplyCommand(kernel as never, policies as never, campaigns as never, {} as never) };
  }

  it("une campagne en échec : les suivantes sont traitées, puis la commande lève", async () => {
    const { applied, cmd } = harness({ failing: [2] });
    await assertRejects(
      () => cmd.call({ ...base, campaigns: [1, 2, 3] } as never),
      Error,
      "apply failed for 1 of 3 campaigns (policy_id: 2)",
    );
    assert.deepStrictEqual(applied, [1, 2, 3]);
  });

  it("toutes les campagnes en échec sont citées", async () => {
    const { cmd } = harness({ failing: [1, 3] });
    await assertRejects(
      () => cmd.call({ ...base, campaigns: [1, 2, 3] } as never),
      Error,
      "apply failed for 2 of 3 campaigns (policy_id: 1, 3)",
    );
  });

  it("aucune campagne en échec : la commande aboutit", async () => {
    const { applied, cmd } = harness({ list: [4, 5] });
    assert.deepStrictEqual(await cmd.call({ ...base } as never), "");
    assert.deepStrictEqual(applied, [4, 5]);
  });

  it("aucune campagne applicable : la commande aboutit", async () => {
    const { cmd } = harness();
    assert.deepStrictEqual(await cmd.call({ ...base } as never), "");
  });

  it("mise à jour des statuts en erreur", async () => {
    const { applied, cmd } = harness({ statusError: new Error("statuses down") });
    await assertRejects(() => cmd.call({ ...base, campaigns: [1] } as never), Error, "statuses down");
    assert.deepStrictEqual(applied, []);
  });

  it("liste des campagnes en erreur", async () => {
    const { cmd } = harness({ list: new Error("list down") });
    await assertRejects(() => cmd.call({ ...base } as never), Error, "list down");
  });

  it("--dry-run sans --out", async () => {
    const { cmd } = harness();
    await assertRejects(() => cmd.call({ ...base, campaigns: [1], dryRun: true } as never), Error, "--out");
  });

  // Fenêtre vide ou inversée : la liste automatique serait vide et l'erreur de saisie passerait inaperçue.
  it("--from égal à --to", async () => {
    const { cmd } = harness();
    await assertRejects(
      () => cmd.call({ ...base, from: "2026-12-02", to: "2026-12-02" } as never),
      Error,
      "from must be before to",
    );
  });
});

describe("campaign:finalize : erreurs", () => {
  it("l'action lève : la commande lève", async () => {
    const kernel = { call: () => Promise.reject(new Error("finalize down")) };
    const cmd = new FinalizeCommand(kernel as never);
    await assertRejects(() => cmd.call({ ...base } as never), Error, "finalize down");
  });

  it("l'action aboutit : la commande aboutit", async () => {
    const cmd = new FinalizeCommand({ call: () => Promise.resolve() } as never);
    assert.deepStrictEqual(await cmd.call({ ...base } as never), "");
  });
});
