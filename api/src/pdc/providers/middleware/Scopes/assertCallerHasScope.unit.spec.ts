import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { ForbiddenException } from "#/ilos/common/index.ts";
import { assertCallerHasScope } from "./assertCallerHasScope.ts";

describe("assertCallerHasScope", () => {
  it("laisse passer un territoire, un opérateur ou un compte registry", () => {
    assertCallerHasScope({ territory_id: 1, role: "territory.user" });
    assertCallerHasScope({ operator_id: 2, role: "operator.application" });
    assertCallerHasScope({ role: "registry.admin" });
  });

  it("refuse un compte partenaire sans périmètre", () => {
    assertThrows(() => assertCallerHasScope({ role: "territory.admin" }), ForbiddenException);
    assertThrows(() => assertCallerHasScope({ role: "operator.user" }), ForbiddenException);
    assertThrows(() => assertCallerHasScope({ territory_id: null, operator_id: null }), ForbiddenException);
    assertThrows(() => assertCallerHasScope({}), ForbiddenException);
  });
});
