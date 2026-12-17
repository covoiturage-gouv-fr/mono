import type { PolicyInterface } from "./common/interfaces/PolicyInterface.ts";
export interface ParamsInterface {
  _id: number;
  territory_id?: number;
  operator_id?: number;
}

export interface ResultInterface extends Required<PolicyInterface> {}

export const handlerConfig = {
  service: "campaign",
  method: "find",
} as const;

export const signature = `${handlerConfig.service}:${handlerConfig.method}` as const;
