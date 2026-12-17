import type { ParamsType, RPCSingleCallType } from "#/ilos/common/index.ts";
import type { UserInterface } from "../types/UserInterface.ts";
import { injectContext } from "./injectContext.ts";

export function createRPCPayload(
  method: string,
  params: ParamsType,
  user?: Partial<UserInterface>,
  metadata?: unknown,
): RPCSingleCallType {
  return injectContext(
    {
      jsonrpc: "2.0",
      id: 1,
      method,
      params,
    },
    user,
    metadata,
  );
}
