import type { ResultType } from "./ResultType.ts";
import type { RPCErrorType } from "./RPCErrorType.ts";
import type { IdType } from "./IdType.ts";

export type RPCSingleResponseType = {
  id: IdType;
  jsonrpc: string;
  result?: ResultType;
  error?: RPCErrorType;
} | void;
