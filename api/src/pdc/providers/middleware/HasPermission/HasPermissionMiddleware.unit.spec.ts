import assert from "node:assert/strict";
import { it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import type { ContextType, ParamsType, ResultType } from "#/ilos/common/index.ts";

import { HasPermissionMiddleware } from "./HasPermissionMiddleware.ts";

const middleware = new HasPermissionMiddleware();

const callFactory = (
  permissions: string[],
): {
  method: string;
  context: ContextType;
  params: ParamsType;
  result: ResultType;
} => ({
  method: "test",
  context: {
    channel: {
      service: "",
      transport: "node:http",
    },
    call: {
      user: {
        permissions,
      },
    },
  },
  params: {},
  result: null,
});

it("Permission middleware: matching 1 permission", async () => {
  const permissions = ["test.ok"];
  const { params, context } = callFactory(permissions);
  assert.deepStrictEqual(
    await middleware.process(params, context, async () => undefined, permissions),
    undefined,
  );
});

it("Permission middleware: no method permissions", async () => {
  const permissions = ["test.ok"];
  const { params, context } = callFactory(permissions);
  await assertRejects(async () => middleware.process(params, context, async () => undefined, []));
});

it("Permission middleware: no user permissions", async () => {
  const { params, context } = callFactory([]);
  await assertRejects(async () => middleware.process(params, context, async () => undefined, ["not-ok"]));
});

it("Permission middleware: different permission", async () => {
  const permissions: string[] = ["test.ok"];
  const { params, context } = callFactory(permissions);
  await assertRejects(async () => middleware.process(params, context, async () => undefined, ["not-ok"]));
});

it("Permission middleware: not matching all permissions", async () => {
  const permissions: string[] = ["perm1"];
  const { params, context } = callFactory(permissions);
  await assertRejects(async () => middleware.process(params, context, async () => undefined, ["perm1", "perm2"]));
});
