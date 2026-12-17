import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { DenoPostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { makeKernel } from "./helpers.ts";

describe("makeKernel", () => {
  it("binds DenoPostgresConnection like the production kernel", async () => {
    const kernel = makeKernel();
    await kernel.bootstrap();
    try {
      assert.ok(kernel.getContainer().get(DenoPostgresConnection) instanceof DenoPostgresConnection);
    } finally {
      await kernel.shutdown();
    }
  });
});
