import { Exception } from "#/ilos/common/index.ts";

export function isAnRPCException(error: unknown): error is Exception {
  return (error as Exception).rpcError !== undefined;
}
