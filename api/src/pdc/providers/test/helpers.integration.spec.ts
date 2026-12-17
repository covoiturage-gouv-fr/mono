import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { makeKernel } from "./helpers.ts";

describe("makeKernel", () => {
  it("binds PostgresConnection like the production kernel", async () => {
    const kernel = makeKernel();
    await kernel.bootstrap();
    try {
      assert.ok(kernel.getContainer().get(PostgresConnection) instanceof PostgresConnection);
    } finally {
      await kernel.shutdown();
    }
  });
});
