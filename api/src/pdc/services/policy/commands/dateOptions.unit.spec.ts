import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { ApplyCommand } from "./ApplyCommand.ts";
import { FinalizeCommand } from "./FinalizeCommand.ts";

// Une date illisible fait échouer la commande au lieu d'être remplacée par la valeur par défaut.
describe("campaign:apply et campaign:finalize : dates invalides", () => {
  const fail = () => Promise.reject(new Error("ne doit pas être appelé"));
  const kernel = { call: fail } as never;
  const stub = { updateAllCampaignStatuses: fail, findApplicableByRange: fail } as never;
  const base = { campaigns: [], tz: "Europe/Paris", override: false, dryRun: false, resync: false, clear: false };

  for (const [option, value] of [["from", "2024-02-30"], ["to", "demain"]]) {
    it(`apply --${option} ${value}`, async () => {
      const cmd = new ApplyCommand(kernel, stub, stub, stub);
      await assertRejects(() => cmd.call({ ...base, [option]: value } as never), Error, value);
    });

    it(`finalize --${option} ${value}`, async () => {
      const cmd = new FinalizeCommand(kernel);
      await assertRejects(() => cmd.call({ ...base, [option]: value } as never), Error, value);
    });
  }
});
