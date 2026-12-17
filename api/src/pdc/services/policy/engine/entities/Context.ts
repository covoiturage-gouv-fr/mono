import type {
  CarpoolInterface,
  MetadataAccessorInterface,
  MetadataRegistryInterface,
  MetadataStoreInterface,
  SerializedIncentiveInterface,
  StatefulContextInterface,
  StatefulIncentiveInterface,
  StatelessContextInterface,
  StatelessIncentiveInterface,
} from "../../interfaces/index.ts";
import type { Timezone } from "#/pdc/providers/validator/types.ts";
import { Incentive } from "./Incentive.ts";
import { MetadataRegistry } from "./MetadataRegistry.ts";

export class StatelessContext implements StatelessContextInterface {
  public incentive: StatelessIncentiveInterface;
  public meta: MetadataRegistryInterface;
  public carpool: CarpoolInterface;
  constructor(
    incentive: StatelessIncentiveInterface,
    meta: MetadataRegistryInterface,
    carpool: CarpoolInterface,
  ) {
    this.incentive = incentive;
    this.meta = meta;
    this.carpool = carpool;
  }

  static fromCarpool(
    policy_id: number,
    carpool: CarpoolInterface,
    tz?: Timezone,
  ): StatelessContext {
    const registry = MetadataRegistry.create(policy_id, carpool.datetime, tz);
    return new StatelessContext(
      Incentive.create(
        policy_id,
        carpool.operator_id,
        carpool.operator_journey_id,
        carpool.datetime,
        registry,
      ) as unknown as StatelessIncentiveInterface, // export<T>() générique non exprimable par Incentive<undefined>
      registry,
      carpool,
    );
  }
}

export class StatefulContext implements StatefulContextInterface {
  public incentive: StatefulIncentiveInterface;
  public meta: MetadataAccessorInterface;
  constructor(
    incentive: StatefulIncentiveInterface,
    meta: MetadataAccessorInterface,
  ) {
    this.incentive = incentive;
    this.meta = meta;
  }

  static async fromIncentive(
    store: MetadataStoreInterface,
    incentiveData: SerializedIncentiveInterface,
  ): Promise<StatefulContext> {
    const incentive = Incentive.import(incentiveData);
    return new StatefulContext(
      incentive,
      await store.load(incentive.getMeta()),
    );
  }
}
