import type { MetadataRegistryInterface, SerializedMetadataVariableDefinitionInterface } from "../index.ts";

export const IncentiveStateEnum = {
  Regular: "regular",
  Null: "null",
  Disabled: "disabled",
} as const;
export type IncentiveStateEnum = (typeof IncentiveStateEnum)[keyof typeof IncentiveStateEnum];

export const IncentiveStatusEnum = {
  Draft: "draft",
  Pending: "pending",
  Validated: "validated",
  Warning: "warning",
  Error: "error",
} as const;
export type IncentiveStatusEnum = (typeof IncentiveStatusEnum)[keyof typeof IncentiveStatusEnum];

export interface SerializedIncentiveInterface<T = number> {
  _id: T;
  policy_id: number;
  operator_id: number;
  operator_journey_id: string;
  datetime: Date;
  statelessAmount: number;
  statefulAmount: number;
  status: IncentiveStatusEnum;
  state: IncentiveStateEnum;
  meta: Array<SerializedMetadataVariableDefinitionInterface>;
}

export interface CommonIncentiveInterface {
  get(): number;
  set(amount: number): void;
}

export interface StatelessIncentiveInterface extends CommonIncentiveInterface {
  export<T = unknown>(): SerializedIncentiveInterface<T>;
  setMeta(registry: MetadataRegistryInterface): void;
}

export interface StatefulIncentiveInterface extends CommonIncentiveInterface {
  export(): SerializedIncentiveInterface<number>;
  getMeta(): MetadataRegistryInterface;
}
