import assert from "node:assert/strict";
import { beforeEach, describe, it } from "node:test";
import { assertRejects, assertThrows } from "#/lib/test/assert.ts";
import type { MetadataCompactionProvider } from "../providers/MetadataCompactionProvider.ts";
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
    const { options } = CompactMetasCommand.ilos as unknown as {
      options: Array<{ signature: string; coerce: (v: string) => number }>;
    };
    return options.find((o) => o.signature.startsWith(signature))!.coerce;
  };

  describe("option conversion", () => {
    for (const option of ["--policy", "--horizon-days"]) {
      it(`${option} parses an integer`, () => {
        assert.deepStrictEqual(coerceOf(option)("12"), 12);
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
    assert.deepStrictEqual(calls.map((c) => c.policyId), [1, 2, 3]);
    const expected = new Date(Date.now() - 62 * 86_400_000).toISOString().slice(0, 10);
    assert.deepStrictEqual(calls[0].before, expected);
  });

  it("compacts a single campaign with --policy", async () => {
    await command.call({ horizonDays: 62, dryRun: true, policy: 2 });
    assert.deepStrictEqual(calls, [{ policyId: 2, before: calls[0].before, dryRun: true }]);
  });

  for (const policy of [0, -1, NaN]) {
    it(`refuses policy ${policy} without any compaction call`, async () => {
      await assertRejects(() => command.call({ horizonDays: 62, dryRun: false, policy }));
      assert.deepStrictEqual(calls, []);
    });
  }

  for (const horizonDays of [0, -5, NaN]) {
    it(`refuses horizon ${horizonDays} without any compaction call`, async () => {
      await assertRejects(() => command.call({ horizonDays, dryRun: false }));
      assert.deepStrictEqual(calls, []);
    });
  }
});
