import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ConfigInterfaceResolver, KernelInterfaceResolver } from "#/ilos/common/index.ts";
import { PolicyStatusEnum } from "../contracts/common/interfaces/PolicyInterface.ts";
import { Policy } from "../engine/entities/Policy.ts";
import { MontluconCommunaute2026 } from "../engine/policies/20260101_Montlucon_2026.ts";
import { generateCarpool } from "../engine/tests/helpers.ts";
import {
  type CarpoolInterface,
  OperatorsEnum,
  PolicyRepositoryProviderInterfaceResolver,
  type SerializedPolicyInterface,
} from "../interfaces/index.ts";
import { InMemoryIncentiveRepository } from "../simulation/InMemoryIncentiveRepository.ts";
import { InMemoryMetadataRepository } from "../simulation/InMemoryMetadataRepository.ts";
import { FinalizeAction } from "./FinalizeAction.ts";
import { subDaysTz, today } from "../helpers/index.ts";

const position = {
  arr: "03007",
  com: "03007",
  aom: "200071082",
  epci: "200071082",
  dep: "03",
  reg: "84",
  country: "XXXXX",
};

const policyDef: SerializedPolicyInterface = {
  _id: 1,
  territory_id: 1,
  territory_selector: { country: ["XXXXX"] },
  name: "",
  start_date: new Date("2026-01-01T00:00:00Z"),
  end_date: new Date("2026-12-31T00:00:00Z"),
  tz: "Europe/Paris",
  handler: MontluconCommunaute2026.id,
  status: PolicyStatusEnum.ACTIVE,
  incentive_sum: 0,
  max_amount: 10_000_000_00,
};

describe("FinalizeAction.finalizeRange", () => {
  it("keeps daily counters across the 6-hour windows", async () => {
    const policy = await Policy.import(policyDef);
    const incentives = new InMemoryIncentiveRepository();

    const at = (hour: number, n: number): CarpoolInterface =>
      generateCarpool({
        operator_uuid: OperatorsEnum.BLABLACAR_DAILY,
        operator_class: "C",
        driver_identity_key: "driver-1",
        operator_journey_id: `journey-${hour}-${n}`,
        datetime: new Date(`2026-02-10T${String(hour).padStart(2, "0")}:00:00Z`),
        start: position,
        end: position,
        driver_revenue: 1_50,
        passenger_contribution: 0,
      });
    // Montluçon caps a driver at 6 trips per day: 4 in one window, 3 in the next
    const carpools = [1, 2, 3, 4].map((n) => at(8, n)).concat([1, 2, 3].map((n) => at(16, n)));

    for (const carpool of carpools) {
      await incentives.createOrUpdateMany([(await policy.processStateless(carpool)).export<undefined>()]);
    }

    const action = new FinalizeAction(
      { find: () => Promise.resolve(policyDef) } as unknown as PolicyRepositoryProviderInterfaceResolver,
      incentives,
      new InMemoryMetadataRepository(),
      {} as KernelInterfaceResolver,
      {} as ConfigInterfaceResolver,
    );
    await action.finalizeRange(new Date("2026-02-10T06:00:00Z"), new Date("2026-02-10T18:00:00Z"));

    assert.deepStrictEqual(incentives.all().map((i) => i.statefulAmount), [150, 150, 150, 150, 150, 150, 0]);
  });
});

describe("FinalizeAction.defaultParams", () => {
  class Exposed extends FinalizeAction {
    params(p: Record<string, unknown>) {
      return this.defaultParams(p);
    }
  }
  function action(latest?: Date) {
    const latestDraftAt: unknown[] = [];
    const incentives = {
      latestDraft: (...args: unknown[]) => {
        latestDraftAt.push(args[0]);
        return Promise.resolve(latest);
      },
    };
    const config = { get: (k: string) => ({ "policies.finalize.to": 2, "policies.finalize.from": 15 })[k] };
    return {
      latestDraftAt,
      action: new Exposed(
        {} as never,
        incentives as never,
        {} as never,
        {} as KernelInterfaceResolver,
        config as unknown as ConfigInterfaceResolver,
      ),
    };
  }

  it("--now : to = J-2 et repli de from calculés depuis l'horloge imposée", async () => {
    const { action: a, latestDraftAt } = action();
    const now = new Date("2026-12-20T03:00:00Z");
    const { from, to } = await a.params({ now: now.toISOString() });
    assert.deepStrictEqual(latestDraftAt, [now]);
    assert.deepStrictEqual(to, subDaysTz(today("Europe/Paris", now), 2));
    assert.deepStrictEqual(from, subDaysTz(today("Europe/Paris", now), 15));
  });

  it("sans --now : horloge système", async () => {
    const draft = new Date("2026-12-01T00:00:00Z");
    const { action: a, latestDraftAt } = action(draft);
    const { from, to } = await a.params({});
    assert.deepStrictEqual(latestDraftAt, [undefined]);
    assert.deepStrictEqual(to, subDaysTz(today("Europe/Paris"), 2));
    assert.deepStrictEqual(from, draft);
  });
});
