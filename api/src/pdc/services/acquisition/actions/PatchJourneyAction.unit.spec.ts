import type { ContextType } from "#/ilos/common/index.ts";
import { CarpoolAcquisitionService } from "#/pdc/providers/carpool/index.ts";
import type { PatchRequest } from "#/pdc/providers/carpool/interfaces/acquisition.ts";
import { OperatorClass, type Position } from "#/pdc/providers/carpool/interfaces/common.ts";
import { PatchJourneyAction, patchParams } from "#/pdc/services/acquisition/actions/PatchJourneyAction.ts";
import type { ParamsInterface } from "#/pdc/services/acquisition/contracts/patch.contract.ts";
import assert from "node:assert/strict";
import { before, describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { InvalidParamsException } from "#/ilos/common/index.ts";

describe("PatchJourneyAction", () => {
  class TestPatchJourneyAction extends PatchJourneyAction {
    public testConvertPayloadToRequest(context: ContextType, params: ParamsInterface): PatchRequest {
      return this.convertPayloadToRequest(context, params);
    }

    public testWrapDatetime(params: ParamsInterface, type: "start" | "end"): { [key: string]: Date | Position } {
      return this.wrapDatetime(params, type);
    }

    public testWrapApiVersion(context: ContextType): { api_version: string } {
      return this.wrapApiVersion(context);
    }

    public testWrapOperatorId(context: ContextType): { operator_id: number } {
      return this.wrapOperatorId(context);
    }

    public testWrapOperatorTripId(params: ParamsInterface): { operator_trip_id?: string } {
      return this.wrapOperatorTripId(params);
    }

    public testWrapOperatorClass(params: ParamsInterface): { operator_class?: OperatorClass } {
      return this.wrapOperatorClass(params);
    }
  }

  // ---------------------------------------------------------------------------
  // SETUP
  // ---------------------------------------------------------------------------
  const context = {
    call: {
      user: {
        operator_id: 1,
      },
      api_version_range: "3",
    },
  } as ContextType;

  const params: ParamsInterface = {
    operator_journey_id: "fad0445a-d839-47cc-bc6e-81c2001a760d",
    operator_trip_id: "f6258505-2fbf-4950-aeac-e914da0fe3c6",
    operator_class: OperatorClass.C,
    incentives: [],
    start: { lat: 0, lon: 0, datetime: new Date("2024-01-01T09:00:00+0100") },
    end: { lat: 0, lon: 0, datetime: new Date("2024-01-01T10:00:00+0100") },
    distance: 10_000,
  };

  let action: TestPatchJourneyAction;

  before(() => {
    const acquisitionService = {} as CarpoolAcquisitionService;
    action = new TestPatchJourneyAction(acquisitionService);
  });

  // ---------------------------------------------------------------------------
  // TESTS
  // ---------------------------------------------------------------------------
  it("should convert payload to request", () => {
    const request: PatchRequest = action.testConvertPayloadToRequest(context, params);

    assert.deepStrictEqual(request, {
      operator_journey_id: params.operator_journey_id,
      operator_trip_id: params.operator_trip_id,
      operator_class: params.operator_class,
      incentives: params.incentives,
      start_datetime: params.start.datetime,
      start_position: { lat: params.start.lat, lon: params.start.lon },
      end_datetime: params.end.datetime,
      end_position: { lat: params.end.lat, lon: params.end.lon },
      distance: params.distance,
      operator_id: 1,
      api_version: "3",
    });
  });

  it("should wrap datetime", () => {
    const start = action.testWrapDatetime(params, "start");
    assert.deepStrictEqual(start, {
      start_datetime: params.start.datetime,
      start_position: { lat: params.start.lat, lon: params.start.lon },
    });
  });

  it("should fail on wrong datetime key", () => {
    try {
      // @ts-expect-error unsupported datetime key
      action.testWrapDatetime(params, "nawak");
    } catch (e) {
      assert.deepStrictEqual((e as Error).message, "Missing 'nawak' parameter");
    }
  });

  it("should wrap api version", () => {
    const apiVersion = action.testWrapApiVersion(context);
    assert.deepStrictEqual(apiVersion, { api_version: "3" });
  });

  it("should wrap operator id", () => {
    const operatorId = action.testWrapOperatorId(context);
    assert.deepStrictEqual(operatorId, { operator_id: 1 });
  });

  it("should fail on missing operator id", () => {
    try {
      // @ts-expect-error missing operator id
      action.testWrapOperatorId({ call: { user: {} } });
    } catch (e) {
      assert.deepStrictEqual((e as Error).message, "Missing 'operator_id' in context");
    }
  });

  it("should wrap operator class", () => {
    const operatorClass = action.testWrapOperatorClass(params);
    assert.deepStrictEqual(operatorClass, { operator_class: OperatorClass.C });
  });

  it("should fail on invalid operator class", () => {
    try {
      // @ts-expect-error invalid operator class
      action.testWrapOperatorClass({ operator_class: "nawak" });
    } catch (e) {
      assert.deepStrictEqual((e as Error).message, "Invalid 'operator_class' parameter");
    }
  });

  it("should wrap operator trip id", () => {
    const operatorTripId = action.testWrapOperatorTripId(params);
    assert.deepStrictEqual(operatorTripId, { operator_trip_id: params.operator_trip_id });
  });
});

describe("PatchJourneyAction versions", () => {
  class Action extends PatchJourneyAction {
    check(range: string, params: ParamsInterface) {
      return this.validateDates(params, { call: { api_version_range: range } } as ContextType);
    }
  }
  const action = new Action({} as CarpoolAcquisitionService);
  const params = (start: string, end: string) =>
    ({
      start: { datetime: new Date(start), lat: 0, lon: 0 },
      end: { datetime: new Date(end), lat: 0, lon: 0 },
    }) as ParamsInterface;
  const v3_5 = ">=3.5.0 <3.6.0";
  const v3_4 = ">=3.4.0 <3.5.0";

  it("v3.5 refuse un départ en l'an 0", () => {
    assertThrows(() => action.check(v3_5, params("0000-01-01T00:00:00Z", "0000-01-01T01:00:00Z")));
  });
  it("v3.5 refuse une fin dans le futur", () => {
    const e = assertThrows(() => action.check(v3_5, params(new Date().toISOString(), "2099-01-01T00:00:00Z"))) as unknown as {
      rpcError: { data: string };
    };
    assert.deepStrictEqual(e.rpcError.data, "La fin du trajet ne peut pas être dans le futur");
  });
  it("v3.5 refuse une fin avant le départ", () => {
    const start = new Date(Date.now() - 1_800_000).toISOString();
    const end = new Date(Date.now() - 3_600_000).toISOString();
    assertThrows(() => action.check(v3_5, params(start, end)));
  });
  it("v3.5 accepte des dates récentes et cohérentes", () => {
    const start = new Date(Date.now() - 3_600_000).toISOString();
    const end = new Date(Date.now() - 1_800_000).toISOString();
    action.check(v3_5, params(start, end));
  });
  it("v3.4 refuse une fin dans le futur, comme la v3.5", () => {
    const e = assertThrows(() => action.check(v3_4, params(new Date().toISOString(), "2099-01-01T00:00:00Z")));
    assert(e instanceof InvalidParamsException);
  });
  it("v3.4 refuse une fin avant le départ", () => {
    const start = new Date(Date.now() - 1_800_000).toISOString();
    const end = new Date(Date.now() - 3_600_000).toISOString();
    assert(assertThrows(() => action.check(v3_4, params(start, end))) instanceof InvalidParamsException);
  });
  it("v3.4 n'applique pas le délai de 24 h", () => {
    action.check(v3_4, params("2024-01-01T09:00:00Z", "2024-01-01T10:00:00Z"));
  });

  describe("patchParams", () => {
    const req = (api_version: string, body: Record<string, unknown>) => ({
      params: { api_version, operator_journey_id: "abc" },
      query: {},
      body,
    });
    it("v3.5 refuse operator_journey_id dans le corps", () => {
      assertThrows(() => patchParams(req("v3.5", { operator_journey_id: "x" })));
    });
    it("v3.4 ignore operator_journey_id du corps : le chemin l'emporte", () => {
      assert.deepStrictEqual(patchParams(req("v3.4", { operator_journey_id: "x", distance: 1 })), {
        operator_journey_id: "abc",
        distance: 1,
      });
    });
    it("v3.5 sans operator_journey_id dans le corps", () => {
      assert.deepStrictEqual(patchParams(req("v3.5", { distance: 1 })), { operator_journey_id: "abc", distance: 1 });
    });
  });
});
