import type { ParamsWithContextType } from "./ParamsWithContextType.ts";
import type { ParamsType } from "./ParamsType.ts";
import type { IdType } from "./IdType.ts";

export type RPCSingleCallType = {
  id?: IdType;
  jsonrpc: string;
  method: string;
  params?: ParamsType | ParamsWithContextType;
};
