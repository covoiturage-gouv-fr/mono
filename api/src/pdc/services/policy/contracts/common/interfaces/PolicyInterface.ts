import type { Timezone } from "#/pdc/providers/validator/types.ts";
import type { BoundedSlices, UnboundedSlices } from "./Slices.ts";

export const PolicyStatusEnum = {
  ACTIVE: "active",
  DRAFT: "draft",
  FINISHED: "finished",
} as const;
export type PolicyStatusEnum = (typeof PolicyStatusEnum)[keyof typeof PolicyStatusEnum];

export const policyStatusValues: PolicyStatusEnum[] = Object.values(
  PolicyStatusEnum,
);

export interface PolicyInterface {
  _id: number;
  territory_id: number;
  name: string;
  start_date: Date;
  end_date: Date;
  status: PolicyStatusEnum;
  handler: string;
  incentive_sum: number;
  params: {
    tz?: Timezone;
    slices?: BoundedSlices | UnboundedSlices;
    operators?: Array<string>;
    allTimeOperators?: Array<string>;
    limits?: {
      glob?: number;
    };
    booster_dates?: Array<string>;
    extras?: unknown;
  };
}
