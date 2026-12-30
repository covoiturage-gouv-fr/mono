import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { safeValue } from "#/lib/logger/tagged.ts";
import sql from "#/lib/pg/sql.ts";
import { CampaignFixtures } from "../../lib/campaigns.ts";
import { cli } from "../../lib/cli.ts";

// Trajets insérés en base, l'API refuse les dates passées ; une semaine par test, la liste des campagnes en dépend.
describe("Campaign commands exit codes", () => {
  const fixtures = new CampaignFixtures();
  const window = (from: string, to: string) => ["--from", from, "--to", to];
  const now = ["--now", "2026-05-01"];

  before(() => fixtures.setup());
  after(() => fixtures.teardown());

  // Message de l'erreur finale, tel que journalisé par runAndExit avant la sortie.
  const failedWith = (message: string) => `[boot] command failed error=${safeValue(message, { maxLength: 512 })}`;
  const amounts = async (policy_id: number) =>
    (await fixtures.incentives(policy_id)).map((i) => [i.operator_journey_id, i.amount, i.status]);

  it("apply: a failing campaign does not stop the others, exits 1", async () => {
    const dates = { start: "2026-02-01T00:00:00+01:00", end: "2026-02-09T00:00:00+01:00" };
    const failing = await fixtures.campaign({ ...dates, handler: "e2e_unknown_handler" });
    const healthy = await fixtures.campaign(dates);
    const journey = await fixtures.carpool({ start: "2026-02-03T08:00:00+01:00" });

    const { code, output } = await cli(["campaign:apply", ...window("2026-02-02", "2026-02-09"), ...now]);

    assert.strictEqual(code, 1, output);
    assert.ok(output.includes(failedWith(`apply failed for 1 of 2 campaigns (policy_id: ${failing})`)), output);
    assert.deepStrictEqual(await amounts(healthy), [[journey, 150, "draft"]]);
  });

  it("apply: a failing trip does not stop the others, exits 1", async () => {
    const policy_id = await fixtures.campaign({
      start: "2026-02-15T00:00:00+01:00",
      end: "2026-02-23T00:00:00+01:00",
    });
    await fixtures.carpool({ start: "2026-02-17T08:00:00+01:00", end_arr: "00000" });
    const journey = await fixtures.carpool({ start: "2026-02-18T08:00:00+01:00" });

    const { code, output } = await cli(["campaign:apply", ...window("2026-02-16", "2026-02-23"), ...now]);

    assert.strictEqual(code, 1, output);
    assert.ok(output.includes(failedWith(`apply failed for 1 of 1 campaigns (policy_id: ${policy_id})`)), output);
    assert.deepStrictEqual(await amounts(policy_id), [[journey, 150, "draft"]]);
  });

  it("apply: campaigns without time span in the window are skipped, unless requested", async () => {
    const [before, from, to, later] = ["2026-02-24", "2026-03-02", "2026-03-09", "2026-03-20"]
      .map((d) => `${d}T00:00:00+01:00`);
    const endsAtFrom = await fixtures.campaign({ start: before, end: from });
    const startsAtTo = await fixtures.campaign({ start: to, end: later });
    await fixtures.campaign({ start: from, end: to, deleted: true });
    const healthy = await fixtures.campaign({ start: from, end: to });
    const journey = await fixtures.carpool({ start: "2026-03-03T08:00:00+01:00" });
    const args = ["campaign:apply", ...window("2026-03-02", "2026-03-09"), ...now];

    const auto = await cli(args);
    assert.strictEqual(auto.code, 0, auto.output);
    assert.deepStrictEqual(await amounts(healthy), [[journey, 150, "draft"]]);

    for (const policy_id of [endsAtFrom, startsAtTo]) {
      const { code, output } = await cli([...args, "-c", String(policy_id)]);
      assert.strictEqual(code, 1, output);
      assert.ok(output.includes(failedWith(`apply failed for 1 of 1 campaigns (policy_id: ${policy_id})`)), output);
    }
  });

  it("apply: an empty window exits 1", async () => {
    const { code, output } = await cli(["campaign:apply", ...window("2026-03-24", "2026-03-24"), ...now]);
    assert.strictEqual(code, 1, output);
    assert.ok(output.includes(failedWith("from must be before to")), output);
  });

  it("finalize: a failure during the command exits 1 and keeps the drafts", async () => {
    const policy_id = await fixtures.campaign({
      start: "2026-04-01T00:00:00+02:00",
      end: "2026-04-08T00:00:00+02:00",
    });
    const journey = await fixtures.carpool({ start: "2026-04-02T08:00:00+02:00" });
    const range = window("2026-04-02", "2026-04-03");
    const applied = await cli(["campaign:apply", ...range, ...now]);
    assert.strictEqual(applied.code, 0, applied.output);

    await fixtures.query(sql`ALTER TABLE policy.policy_metas RENAME TO policy_metas_e2e`);
    try {
      const { code, output } = await cli(["campaign:finalize", ...range, ...now]);
      assert.strictEqual(code, 1, output);
      assert.ok(output.includes("finalize stateful start"), output);
    } finally {
      await fixtures.query(sql`ALTER TABLE policy.policy_metas_e2e RENAME TO policy_metas`);
    }
    assert.deepStrictEqual(await amounts(policy_id), [[journey, 150, "draft"]]);

    const { code, output } = await cli(["campaign:finalize", ...range, ...now]);
    assert.strictEqual(code, 0, output);
    assert.deepStrictEqual(await amounts(policy_id), [[journey, 150, "validated"]]);
  });

  it("apply: APP_DISABLE_POLICY_PROCESSING exits 0 without any incentive", async () => {
    const policy_id = await fixtures.campaign({
      start: "2026-04-13T00:00:00+02:00",
      end: "2026-04-20T00:00:00+02:00",
    });
    await fixtures.carpool({ start: "2026-04-14T08:00:00+02:00" });

    const { code, output } = await cli(
      ["campaign:apply", ...window("2026-04-13", "2026-04-20"), ...now],
      { APP_DISABLE_POLICY_PROCESSING: "true" },
    );

    assert.strictEqual(code, 0, output);
    assert.ok(output.includes("apply disabled"), output);
    assert.deepStrictEqual(await amounts(policy_id), []);
  });
});
