import { type PolicyInterface, PolicyStatusEnum } from "./common/interfaces/PolicyInterface.ts";

export interface ParamsInterface {
  datetime?: Date;
  territory_id?: number | null;
  operator_id?: number | null;
  status?: PolicyStatusEnum;
}

export type SingleResultInterface = Omit<PolicyInterface, "description" | "handler">;

export type ResultInterface = Array<SingleResultInterface>;

export const handlerConfig = {
  service: "campaign",
  method: "list",
} as const;

export const signature = `${handlerConfig.service}:${handlerConfig.method}` as const;
