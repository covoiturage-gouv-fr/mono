import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import sql from "#/lib/pg/sql.ts";
import { API } from "../../lib/API.ts";
import { CampaignFixtures, MASSY, PALAISEAU } from "../../lib/campaigns.ts";
import { cli } from "../../lib/cli.ts";
import { createOperatorJourney, type JourneyType } from "../../lib/journey.ts";
import type { CreateJourneyResponse } from "../../lib/types.ts";

const HOUR = 3600_000;
const DAY = 24 * HOUR;

// Dates relatives : l'API refuse un trajet futur ou de plus de 24 h.
describe("Campaign process", () => {
  const fixtures = new CampaignFixtures();
  const now = Date.now();
  const day = (offset: number) => new Date(now + offset * DAY).toISOString().slice(0, 10);
  const range = ["--from", day(-2), "--to", day(2)];
  const journeys: string[] = [];
  let policy_id: number;

  before(async () => {
    await fixtures.setup();
    policy_id = await fixtures.campaign({
      start: new Date(now - 3 * DAY),
      end: new Date(now + 3 * DAY),
      max_amount: 5_00,
    });
  });

  after(() => fixtures.teardown());

  const incentives = async () =>
    (await fixtures.incentives(policy_id)).map((i) => [
      journeys.indexOf(i.operator_journey_id),
      i.result,
      i.amount,
      i.status,
    ]);

  it("acquires the journeys through the API", async () => {
    const { access_key, secret_key } = await fixtures.admin.createCredentials(fixtures.operator_id);
    const http = new API();
    await http.authenticate(access_key, secret_key);

    for (const [hours, distance] of [[9, 10_000], [7, 10_000], [5, 4_000]]) {
      const journey = await createOperatorJourney({
        operator_class: "C",
        distance,
        start: { datetime: new Date(now - hours * HOUR).toISOString(), lat: MASSY.lat, lon: MASSY.lon },
        end: { lat: PALAISEAU.lat, lon: PALAISEAU.lon },
        passenger: { seats: 2 },
      } as Partial<JourneyType>);
      const res = await http.post<CreateJourneyResponse>("/v3/journeys", journey);
      assert.strictEqual(res.status, 201);
      journeys.push(journey.operator_journey_id);
    }
  });

  it("acquisition:geo resolves the journeys", async () => {
    // Fenêtre bornée : les autres scénarios envoient des positions aléatoires, résolues par des API externes.
    const { code, output } = await cli([
      "acquisition:geo",
      "--after",
      new Date(now - 9 * HOUR).toISOString(),
      "--until",
      new Date(now - 4 * HOUR).toISOString(),
    ]);
    assert.strictEqual(code, 0, output);

    const rows = await fixtures.query(sql`
      SELECT s.acquisition_status::text AS status, g.start_geo_code AS start, g.end_geo_code AS end
      FROM carpool_v2.carpools c
      JOIN carpool_v2.status s ON s.carpool_id = c._id
      JOIN carpool_v2.geo g ON g.carpool_id = c._id
      WHERE c.operator_id = ${fixtures.operator_id}
    `);
    assert.deepStrictEqual(rows, Array(3).fill({ status: "processed", start: MASSY.arr, end: PALAISEAU.arr }));
  });

  it("campaign:apply stores the draft incentives", async () => {
    const { code, output } = await cli(["campaign:apply", ...range]);
    assert.strictEqual(code, 0, output);
    // 2 passagers à 1,50 € ; le dernier trajet est sous la distance minimale
    assert.deepStrictEqual(await incentives(), [[0, 300, 300, "draft"], [1, 300, 300, "draft"], [2, 0, 0, "draft"]]);
  });

  it("campaign:finalize caps the amounts and validates the incentives", async () => {
    const { code, output } = await cli(["campaign:finalize", ...range]);
    assert.strictEqual(code, 0, output);
    // enveloppe de 5 € : il reste 2 € pour le deuxième trajet
    assert.deepStrictEqual(
      await incentives(),
      [[0, 300, 300, "validated"], [1, 300, 200, "validated"], [2, 0, 0, "validated"]],
    );
  });
});
