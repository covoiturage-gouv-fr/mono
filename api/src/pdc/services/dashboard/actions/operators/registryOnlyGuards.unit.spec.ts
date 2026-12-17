import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { hasPermissionMiddleware } from "#/pdc/providers/middleware/index.ts";
import { DeleteTerritoryActionV2 } from "#/pdc/services/territory/actions/group/DeleteTerritoryActionV2.ts";
import { CreateOperatorAction } from "./CreateOperatorAction.ts";
import { DeleteOperatorAction } from "./DeleteOperatorAction.ts";

// Seul le registre crée ou supprime opérateurs et territoires : aucun périmètre opérateur/territoire.
const cases = [
  [CreateOperatorAction, "registry.operator.create"],
  [DeleteOperatorAction, "registry.operator.delete"],
  [DeleteTerritoryActionV2, "registry.territory.delete"],
] as const;

describe("actions réservées au registre", () => {
  for (const [action, permission] of cases) {
    it(`${action.name} : permission ${permission} seule`, () => {
      const middlewares = (action.ilos as unknown as { middlewares: unknown[] }).middlewares;
      assert.deepStrictEqual(middlewares.slice(1), [hasPermissionMiddleware(permission)]);
    });
  }
});
