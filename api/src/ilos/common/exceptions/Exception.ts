import type { RPCErrorType } from "../types/call/RPCErrorType.ts";

export class Exception extends Error {
  rpcError?: RPCErrorType;
  nolog?: boolean;
  httpCode?: number;
  // Type RFC 9457 stable (v3.5+), sinon déduit du statut HTTP.
  problem?: { type: string; detail?: string };
}
