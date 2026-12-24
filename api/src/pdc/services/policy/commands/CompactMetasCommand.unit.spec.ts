import "dep:reflect-metadata";
import { assertEquals, assertRejects, assertThrows } from "dep:assert";
import { beforeEach, describe, it } from "dep:testing-bdd";
import { identifierCfg } from "@/ilos/cli/constants.ts";
import { MetadataCompactionProvider } from "../providers/MetadataCompactionProvider.ts";
import { CompactMetasCommand } from "./CompactMetasCommand.ts";

describe("CompactMetasCommand", () => {
  let calls: Array<{ policyId: number; before: string; dryRun?: boolean }>;
  let command: CompactMetasCommand;

  beforeEach(() => {
    calls = [];
    const compaction = {
      listPolicyIds: () => Promise.resolve([1, 2, 3]),
      compact: (policyId: number, before: string, o: { dryRun?: boolean }) => {
        calls.push({ policyId, before, dryRun: o.dryRun });
        return Promise.resolve(0);
      },
    } as unknown as MetadataCompactionProvider;
    command = new CompactMetasCommand(compaction);
  });

  const coerceOf = (signature: string) => {
    const cfg = Reflect.getMetadata(identifierCfg, CompactMetasCommand);
    return cfg.options.find((o: { signature: string }) => o.signature.startsWith(signature)).coerce as (
      v: string,
    ) => number;
  };

  describe("option conversion", () => {
    for (const option of ["--policy", "--horizon-days"]) {
      it(`${option} parses an integer`, () => {
        assertEquals(coerceOf(option)("12"), 12);
      });
      for (const bad of ["", "abc", "6x"]) {
        it(`${option} rejects ${JSON.stringify(bad)}`, () => {
          assertThrows(() => coerceOf(option)(bad));
        });
      }
    }
  });

  it("compacts every campaign without --policy, horizon 62 days by default", async () => {
    await command.call({ horizonDays: 62, dryRun: false });
    assertEquals(calls.map((c) => c.policyId), [1, 2, 3]);
    const expected = new Date(Date.now() - 62 * 86_400_000).toISOString().slice(0, 10);
    assertEquals(calls[0].before, expected);
  });

  it("compacts a single campaign with --policy", async () => {
    await command.call({ horizonDays: 62, dryRun: true, policy: 2 });
    assertEquals(calls, [{ policyId: 2, before: calls[0].before, dryRun: true }]);
  });

  for (const policy of [0, -1, NaN]) {
    it(`refuses policy ${policy} without any compaction call`, async () => {
      await assertRejects(() => command.call({ horizonDays: 62, dryRun: false, policy }));
      assertEquals(calls, []);
    });
  }

  for (const horizonDays of [0, -5, NaN]) {
    it(`refuses horizon ${horizonDays} without any compaction call`, async () => {
      await assertRejects(() => command.call({ horizonDays, dryRun: false }));
      assertEquals(calls, []);
    });
  }
});
