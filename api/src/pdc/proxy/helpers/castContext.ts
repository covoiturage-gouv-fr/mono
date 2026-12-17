import type { ContextType } from "#/ilos/common/index.ts";
import type { UserInterface } from "../types/UserInterface.ts";

export function castContext(
  user?: Partial<UserInterface>,
  metadata?: unknown,
): ContextType {
  const call = { user, metadata };

  return {
    call,
    channel: {
      service: "proxy",
      transport: "node:http",
    },
  };
}
