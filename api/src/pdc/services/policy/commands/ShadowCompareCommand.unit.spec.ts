import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { ShadowCompareCommand } from "./ShadowCompareCommand.ts";

describe("shadow:compare, garde-fous", () => {
  const run = (options: object, env: Record<string, string>) =>
    Object.assign(new ShadowCompareCommand({} as never), { env }).call(options);
  const ok = { from: "2026-12-12T00:00:00Z", to: "2026-12-13T00:00:00Z", out: "/tmp/x.csv" };

  it("refusé hors APP_ENV=shadow", async () => {
    await assertRejects(() => run(ok, { APP_ENV: "demo" }), Error, "APP_ENV=shadow");
  });

  it("--from, --to et --out obligatoires", async () => {
    for (const missing of ["from", "to", "out"]) {
      const options = { ...ok, [missing]: undefined };
      await assertRejects(() => run(options, { APP_ENV: "shadow" }), Error, "obligatoires");
    }
  });

  it("dates avec fuseau, --to après --from", async () => {
    await assertRejects(() => run({ ...ok, to: "2026-12-13" }, { APP_ENV: "shadow" }), Error, "--to");
    await assertRejects(() => run({ ...ok, to: ok.from }, { APP_ENV: "shadow" }), Error, "--to");
  });
});
