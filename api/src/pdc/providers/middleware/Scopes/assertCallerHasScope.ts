import { ForbiddenException } from "@/ilos/common/index.ts";

type CallerScope = { territory_id?: number | null; operator_id?: number | null; role?: string };

// Fail-closed : seul un compte registry peut n'avoir ni territoire ni opérateur.
export function assertCallerHasScope(params: CallerScope): void {
  if (params.territory_id || params.operator_id) return;
  if (!params.role?.startsWith("registry.")) throw new ForbiddenException();
}
