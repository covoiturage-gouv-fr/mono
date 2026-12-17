import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ForbiddenException, InvalidRequestException, UnauthorizedException } from "#/ilos/common/index.ts";
import { assertRejects } from "#/lib/test/assert.ts";
import { EnforceOperatorMiddleware } from "./EnforceOperatorMiddleware.ts";

const run = (params: Record<string, unknown>, user: Record<string, unknown> | undefined) => {
  const next = (p: unknown) => Promise.resolve(p);
  // deno-lint-ignore no-explicit-any
  return new EnforceOperatorMiddleware().process(params as any, { call: { user } } as any, next as any);
};

describe("EnforceOperatorMiddleware", () => {
  it("laisse passer un opérateur sur son propre identifiant", async () => {
    assert.deepStrictEqual(await run({ operator_id: 3 }, { role: "operator.admin", operator_id: 3 }), {
      operator_id: 3,
    });
  });

  it("refuse un opérateur sur un autre identifiant", async () => {
    await assertRejects(() => run({ operator_id: 4 }, { role: "operator.admin", operator_id: 3 }), ForbiddenException);
  });

  it("refuse un rôle absent", async () => {
    await assertRejects(() => run({ operator_id: 3 }, undefined), UnauthorizedException);
  });

  it("registry.admin : operator_id requis dans les paramètres", async () => {
    await assertRejects(() => run({}, { role: "registry.admin" }), InvalidRequestException);
    assert.deepStrictEqual(await run({ operator_id: 9 }, { role: "registry.admin" }), { operator_id: 9 });
  });

  for (const bad of [null, 0, -1, 1.5, "3", Number.NaN]) {
    it(`refuse un non admin dont l'identifiant de session est ${String(bad)}`, async () => {
      await assertRejects(
        () => run({ operator_id: bad }, { role: "operator.admin", operator_id: bad }),
        ForbiddenException,
      );
    });
  }

  it("refuse un non admin sans identifiant de session", async () => {
    await assertRejects(() => run({ operator_id: 3 }, { role: "operator.admin" }), UnauthorizedException);
  });
});
