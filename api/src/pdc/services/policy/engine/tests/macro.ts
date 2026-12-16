import assert from "node:assert/strict";
import { PolicyStatusEnum } from "../../contracts/common/interfaces/PolicyInterface.ts";
import {
  type CarpoolInterface,
  MetadataLifetime,
  MetadataRepositoryProviderInterfaceResolver,
  type PolicyHandlerInterface,
  type SerializedIncentiveInterface,
  type SerializedPolicyInterface,
  type SerializedStoredMetadataInterface,
} from "../../interfaces/index.ts";
import { MetadataStore } from "../entities/MetadataStore.ts";
import { Policy } from "../entities/Policy.ts";
import { generateCarpool } from "./helpers.ts";

interface ProcessParams {
  carpool: Array<Partial<CarpoolInterface>>;
  handler?: PolicyHandlerInterface;
  policy?: Partial<SerializedPolicyInterface>;
  meta?: Array<{ key: string; value: number } & Partial<SerializedStoredMetadataInterface>>;
  lifetime?: MetadataLifetime;
}

interface ProcessResult {
  incentive: Array<number>;
  meta?: Array<{ key: string; value: number }>;
}

class MemoryMetadataRepository implements MetadataRepositoryProviderInterfaceResolver {
  public data: SerializedStoredMetadataInterface[];
  constructor(data: SerializedStoredMetadataInterface[] = []) {
    this.data = data;
  }

  async get(): Promise<SerializedStoredMetadataInterface[]> {
    return this.data;
  }

  async set(data: SerializedStoredMetadataInterface[]): Promise<void> {
    this.data = data;
  }
}

export const makeProcessHelper = (cp?: CarpoolInterface) => {
  return async (
    input: ProcessParams,
    expected: ProcessResult,
  ) => {
    const inputMeta: Array<SerializedStoredMetadataInterface> = (input.meta || []).map((m) => ({
      datetime: new Date(),
      policy_id: 1,
      ...m,
    }));
    const carpools = input.carpool.map((c) => generateCarpool(c, cp));
    const [start_date, end_date] = carpools
      .map((c) => c.datetime)
      .reduce(
        (
          [oldest, newest],
          i,
        ) => [i < oldest ? i : oldest, i > newest ? i : newest],
        [new Date(), new Date()],
      );

    const policyDef: SerializedPolicyInterface = {
      start_date,
      end_date,
      _id: 1,
      territory_id: 1,
      territory_selector: {
        country: ["XXXXX"],
      },
      name: "",
      status: PolicyStatusEnum.ACTIVE,
      tz: "Europe/Paris",
      handler: "",
      incentive_sum: 0,
      max_amount: 10_000_000_00,
      ...(input.policy || {}),
    };

    const policy = input.handler
      ? new Policy(
        policyDef._id,
        policyDef.territory_id,
        policyDef.territory_selector,
        policyDef.name,
        policyDef.start_date,
        policyDef.end_date,
        policyDef.tz,
        input.handler,
        policyDef.status,
        policyDef.incentive_sum,
        undefined,
        policyDef.perimeters,
      )
      : await Policy.import(policyDef);
    const store = new MetadataStore(new MemoryMetadataRepository(inputMeta));
    const incentives: SerializedIncentiveInterface[] = [];
    for (const carpool of carpools) {
      const statelessIncentive = await policy.processStateless(carpool);
      const statefulIncentive = await policy.processStateful(
        store,
        statelessIncentive.export(),
      );
      incentives.push(statefulIncentive.export());
    }

    assert.deepStrictEqual(
      incentives.map((i) => i.statefulAmount),
      expected.incentive,
    );

    if (expected.meta) {
      assert.deepStrictEqual(
        (await store.store(input.lifetime || MetadataLifetime.Day))
          .map((m) => ({ key: m.key, value: m.value })),
        expected.meta.map((m) => ({ key: m.key, value: m.value })),
      );
    }
  };
};

export const process = makeProcessHelper();
