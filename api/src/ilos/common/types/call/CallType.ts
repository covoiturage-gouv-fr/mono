import type { ResultType } from "./ResultType.ts";
import type { ContextType } from "./ContextType.ts";
import type { ParamsType } from "./ParamsType.ts";

export type CallType<P = ParamsType, C = ContextType, R = ResultType> = {
  method: string;
  context: C;
  params: P;
  result?: R;
};
