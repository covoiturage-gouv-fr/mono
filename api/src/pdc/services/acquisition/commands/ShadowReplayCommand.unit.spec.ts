import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { ShadowReplayCommand } from "./ShadowReplayCommand.ts";

describe("shadow:replay, garde-fous", () => {
  const fail = () => {
    throw new Error("ne doit pas être appelé");
  };
  const run = (options: object, env: Record<string, string>) =>
    Object.assign(new ShadowReplayCommand(fail as never, fail as never, fail as never), { env }).call(options as never);

  it("refusé hors APP_ENV=shadow", async () => {
    await assertRejects(
      () => run({ from: "2026-12-12T10:35:00Z", dryRun: false }, { APP_ENV: "production" }),
      Error,
      "APP_ENV=shadow",
    );
  });

  it("--from obligatoire, date-heure avec fuseau", async () => {
    await assertRejects(() => run({ dryRun: false }, { APP_ENV: "shadow" }), Error, "--from");
    await assertRejects(() => run({ from: "2026-12-12", dryRun: false }, { APP_ENV: "shadow" }), Error, "--from");
  });

  it("--rate positif", async () => {
    await assertRejects(
      () => run({ from: "2026-12-12T10:35:00Z", rate: 0, dryRun: false }, { APP_ENV: "shadow" }),
      Error,
      "--rate",
    );
  });

  it("--to après --from", async () => {
    await assertRejects(
      () => run({ from: "2026-12-12T10:35:00Z", to: "2026-12-12T10:00:00Z", dryRun: false }, { APP_ENV: "shadow" }),
      Error,
      "--to",
    );
  });
});
