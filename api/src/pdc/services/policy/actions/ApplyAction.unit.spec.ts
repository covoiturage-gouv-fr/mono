import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import sinon from "sinon";
import { Policy } from "../engine/entities/Policy.ts";
import { generateCarpool } from "../engine/tests/helpers.ts";
import {
  type CarpoolInterface,
  IncentiveRepositoryProviderInterfaceResolver,
  PolicyRepositoryProviderInterfaceResolver,
  TerritoryRepositoryProviderInterfaceResolver,
  TripRepositoryProviderInterfaceResolver,
} from "../interfaces/index.ts";
import { ApplyAction } from "./ApplyAction.ts";

describe("ApplyAction", () => {
  const from = new Date("2026-10-01T00:00:00Z");
  const to = new Date("2026-10-08T00:00:00Z");

  let stored: string[];
  let released: boolean;
  let storeError: Error | undefined;
  let tripArgs: unknown[];

  function setup(carpools: CarpoolInterface[]): ApplyAction {
    const policyRepository = {
      find: async () => ({ _id: 1, territory_id: 1 }),
    } as unknown as PolicyRepositoryProviderInterfaceResolver;

    const territoryRepository = {
      findPerimeters: async () => [],
    } as unknown as TerritoryRepositoryProviderInterfaceResolver;

    const incentiveRepository = {
      createOrUpdateMany: async (data: Array<{ operator_journey_id: string }>) => {
        if (storeError) throw storeError;
        stored.push(...data.map((i) => i.operator_journey_id));
      },
    } as unknown as IncentiveRepositoryProviderInterfaceResolver;

    const tripRepository = {
      async *findTripByPolicy(...args: unknown[]) {
        tripArgs = args;
        try {
          yield carpools;
        } finally {
          released = true;
        }
      },
    } as unknown as TripRepositoryProviderInterfaceResolver;

    return new ApplyAction(policyRepository, incentiveRepository, tripRepository, territoryRepository);
  }

  beforeEach(() => {
    stored = [];
    released = false;
    storeError = undefined;
    sinon.stub(Policy, "import").resolves({
      _id: 1,
      start_date: new Date("2026-01-01T00:00:00Z"),
      end_date: new Date("2027-01-01T00:00:00Z"),
      processStateless: async (carpool: CarpoolInterface) => {
        if (!carpool.end) throw new TypeError("Cannot read properties of null (reading 'aom')");
        return { export: () => ({ operator_journey_id: carpool.operator_journey_id }) };
      },
    } as unknown as Policy);
  });

  afterEach(() => {
    sinon.restore();
  });

  it("should store the other trips then throw when a trip fails", async () => {
    const action = setup([
      generateCarpool({ operator_journey_id: "ok-1" }),
      generateCarpool({ operator_journey_id: "ko", end: null as unknown as CarpoolInterface["end"] }),
      generateCarpool({ operator_journey_id: "ok-2" }),
    ]);

    await assertRejects(() => action.handle({ policy_id: 1, from, to }), Error, "1 trip(s) failed");

    assert.deepStrictEqual(stored, ["ok-1", "ok-2"]);
    assert.deepStrictEqual(released, true);
  });

  it("should reject a policy starting exactly at the end of the range", async () => {
    const action = setup([]);
    const start = new Date("2026-01-01T00:00:00Z");

    await assertRejects(
      () => action.handle({ policy_id: 1, from: new Date("2025-12-25T00:00:00Z"), to: start }),
      Error,
      "Invalid params",
    );
  });

  it("should release the cursor when processing fails", async () => {
    storeError = new Error("store failed");
    const action = setup([generateCarpool({ operator_journey_id: "ok-1" })]);

    await assertRejects(() => action.handle({ policy_id: 1, from, to }), Error, "store failed");

    assert.deepStrictEqual(released, true);
  });

  it("should report every trip and replace the perimeter when asked", async () => {
    const perimeters = [{ version: 1, arr: ["34172"], valid_from: new Date(0), valid_to: null }];
    const action = setup([
      generateCarpool({ operator_journey_id: "ok-1" }),
      generateCarpool({ operator_journey_id: "ko", end: null as unknown as CarpoolInterface["end"] }),
    ]);

    const seen: Array<[string, boolean, string | undefined]> = [];
    await action.processPolicy(1, from, to, true, {
      perimeters,
      onTrip: (c, incentive, reason) => seen.push([c.operator_journey_id, !!incentive, reason]),
    });

    assert.deepStrictEqual(seen, [["ok-1", true, undefined], ["ko", false, "TypeError"]]);
    assert.deepStrictEqual((Policy.import as sinon.SinonStub).firstCall.args[0].perimeters, perimeters);
    assert.deepStrictEqual(tripArgs[5], ["34172"]);
  });
});
