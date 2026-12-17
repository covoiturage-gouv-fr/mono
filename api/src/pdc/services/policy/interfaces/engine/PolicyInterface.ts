import type { Timezone } from "../../../../providers/validator/index.ts";
import { PolicyStatusEnum } from "../../contracts/common/interfaces/PolicyInterface.ts";
import {
  type BoundedSlices,
  type CarpoolInterface,
  type MetadataAccessorInterface,
  type MetadataRegistryInterface,
  type MetadataStoreInterface,
  OperatorsEnum,
  type SerializedIncentiveInterface,
  type SliceInterface,
  type StatefulIncentiveInterface,
  type StatelessIncentiveInterface,
  type TerritorySelectorsInterface,
  type UnboundedSlices,
} from "../index.ts";
import type { TerritoryPerimeterInterface } from "#/pdc/services/territory/contracts/common/interfaces/TerritoryPerimeterInterface.ts";

export interface PolicyInterface {
  _id: number;
  territory_id: number;
  territory_selector: TerritorySelectorsInterface;
  name: string;
  start_date: Date;
  end_date: Date;
  tz: Timezone;
  handler: PolicyHandlerInterface;
  status: PolicyStatusEnum;
  perimeters?: TerritoryPerimeterInterface[];

  export(): SerializedPolicyInterface;
  processStateless(
    carpool: CarpoolInterface,
    onReject?: (reason: string) => void,
  ): Promise<StatelessIncentiveInterface>;
  processStateful(
    store: MetadataStoreInterface,
    incentive: SerializedIncentiveInterface,
  ): Promise<StatefulIncentiveInterface>;
  params(): PolicyHandlerParamsInterface;
}

export interface SerializedPolicyInterface {
  _id: number;
  territory_id: number;
  territory_selector: TerritorySelectorsInterface;
  name: string;
  descriptive_sheet_url?: string;
  start_date: Date;
  end_date: Date;
  tz: Timezone;
  handler: string;
  status: PolicyStatusEnum;
  incentive_sum: number;
  max_amount: number;
  perimeters?: TerritoryPerimeterInterface[];
}

export interface PolicyHandlerStaticInterface {
  readonly id: string;
  readonly tz?: Timezone;
  readonly boosterDates?: string[];
  // deno-lint-ignore no-explicit-any -- chaque politique fixe sa propre signature
  mode?<T>(date: Date, ...args: any[]): T;
  /**
   * Optional max amount to spend for the policy
   */
  new (max_amount: number): PolicyHandlerInterface;
}

export interface PolicyHandlerParamsInterface {
  tz?: Timezone;
  slices?: RunnableSlices | BoundedSlices;
  operators?: Array<OperatorsEnum>;
  allTimeOperators?: Array<OperatorsEnum>;
  limits?: { glob?: number };
  booster_dates?: Array<string>;
  extras?: unknown;
}

export interface PolicyHandlerInterface {
  max_amount?: number;
  load(): Promise<void>;
  processStateless(context: StatelessContextInterface): void;
  processStateful(context: StatefulContextInterface): void;
  params(): PolicyHandlerParamsInterface;
  getOperators?(datetime?: Date): OperatorsEnum[];
}

export type StatelessRuleHelper<P> = (
  ctx: StatelessContextInterface,
  params: P,
) => boolean;

export interface StatefulContextInterface {
  incentive: StatefulIncentiveInterface;
  meta: MetadataAccessorInterface;
}

export interface StatelessContextInterface {
  incentive: StatelessIncentiveInterface;
  meta: MetadataRegistryInterface;
  carpool: CarpoolInterface;
  policy_territory_selector?: TerritorySelectorsInterface;
  policy_max_amount?: number;
  // deno-lint-ignore no-explicit-any
  data?: Record<string, any>;
}

/**
 * Extend the public bounded and unbounded slices with a runnable function
 * for use in the policy calculations
 */
export type RunnableSlice<TFunction> = SliceInterface & { fn: TFunction };
export type RunnableSlices =
  | BoundedSlices<RunnableSlice<(ctx: StatelessContextInterface) => number>>
  | UnboundedSlices<RunnableSlice<(ctx: StatelessContextInterface) => number>>;
