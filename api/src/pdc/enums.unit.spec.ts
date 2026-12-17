import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { CacheTTL } from "#/pdc/proxy/middlewares/cache/types.ts";
import { BucketName } from "#/pdc/providers/storage/interfaces/BucketName.ts";
import {
  CarpoolAcquisitionStatusEnum,
  CarpoolAnomalyStatusEnum,
  CarpoolFraudStatusEnum,
  CarpoolStatusEnum,
  IncentiveCounterpartTarget,
  OperatorClass,
} from "#/pdc/providers/carpool/interfaces/common.ts";
import { MetadataLifetime } from "#/pdc/services/policy/interfaces/engine/MetadataInterface.ts";
import { OperatorsEnum } from "#/pdc/services/policy/interfaces/engine/OperatorsEnum.ts";
import { IncentiveStateEnum, IncentiveStatusEnum } from "#/pdc/services/policy/interfaces/engine/IncentiveInterface.ts";
import { TerritoryCodeEnum as SeedTerritoryCodeEnum } from "#/pdc/providers/migration/seeds/territories.ts";
import {
  PolicyStatusEnum,
  policyStatusValues,
} from "#/pdc/services/policy/contracts/common/interfaces/PolicyInterface.ts";
import { TerritoryCodeEnum } from "#/pdc/services/territory/contracts/common/interfaces/TerritoryCodeInterface.ts";
import { LogLevels } from "#/pdc/services/export/services/LogService.ts";
import { ExportStatus, ExportTarget } from "#/pdc/services/export/models/Export.ts";
import { ExportLogEvent } from "#/pdc/services/export/models/ExportLog.ts";
import { LimitCounterTypeEnum, LimitTargetEnum } from "#/pdc/services/policy/engine/helpers/limits.ts";

// Numeric TS enums also expose reverse keys; only the declared members matter.
const members = (e: object) => Object.fromEntries(Object.entries(e).filter(([k]) => Number.isNaN(Number(k))));

describe("enums runtime values", () => {
  it("numeric enums", () => {
    assert.deepStrictEqual(members(LimitTargetEnum), { Driver: 0, Passenger: 1 });
    assert.deepStrictEqual(members(LimitCounterTypeEnum), { Seats: 0, Trip: 1, DistinctTrip: 2, Amount: 3, Other: 4 });
    assert.deepStrictEqual(members(MetadataLifetime), { Carpool: -1, Day: 0, Month: 1, Always: 2, Year: 3 });
    assert.deepStrictEqual(members(CacheTTL), {
      SECOND: 1,
      MINUTE: 60,
      HOUR: 3600,
      DAY: 86400,
      WEEK: 604800,
      MONTH: 2628000,
      YEAR: 31536000,
    });
  });

  it("carpool enums", () => {
    assert.deepStrictEqual(members(OperatorClass), { A: "A", B: "B", C: "C" });
    assert.deepStrictEqual(members(IncentiveCounterpartTarget), { Driver: "driver", Passenger: "passenger" });
    assert.deepStrictEqual(members(CarpoolStatusEnum), {
      AcquisitionError: "acquisition_error",
      ValidationError: "validation_error",
      NormalizationError: "normalization_error",
      TermsViolationError: "terms_violation_error",
      FraudError: "fraud_error",
      AnomalyError: "anomaly_error",
      Ok: "ok",
      Canceled: "canceled",
      Pending: "pending",
      Unknown: "unknown",
    });
    assert.deepStrictEqual(members(CarpoolAcquisitionStatusEnum), {
      Received: "received",
      Updated: "updated",
      Processed: "processed",
      Failed: "failed",
      Canceled: "canceled",
      Expired: "expired",
      TermsViolationError: "terms_violation_error",
    });
    const passFail = { Pending: "pending", Passed: "passed", Failed: "failed" };
    assert.deepStrictEqual(members(CarpoolFraudStatusEnum), passFail);
    assert.deepStrictEqual(members(CarpoolAnomalyStatusEnum), passFail);
  });

  it("policy enums", () => {
    assert.deepStrictEqual(members(PolicyStatusEnum), { ACTIVE: "active", DRAFT: "draft", FINISHED: "finished" });
    assert.deepStrictEqual(policyStatusValues, ["active", "draft", "finished"]);
    assert.deepStrictEqual(members(IncentiveStateEnum), { Regular: "regular", Null: "null", Disabled: "disabled" });
    assert.deepStrictEqual(members(IncentiveStatusEnum), {
      Draft: "draft",
      Pending: "pending",
      Validated: "validated",
      Warning: "warning",
      Error: "error",
    });
  });

  it("OperatorsEnum", () => {
    assert.deepStrictEqual(Object.keys(members(OperatorsEnum)).length, 42);
    assert.deepStrictEqual(OperatorsEnum.ATCHOUM, "25a8774f-8708-4cf7-8527-446106b64a35");
    assert.deepStrictEqual(OperatorsEnum.KAROS, "10c5fbcc-08b5-490e-a2cc-8ee2890f0a80");
    assert.deepStrictEqual(OperatorsEnum.YNSTANT, "d0f41313-3424-4b89-8045-076e88177e7d");
    assert.deepStrictEqual(Object.values(OperatorsEnum).join(","), OPERATOR_UUIDS);
  });

  it("territory enums", () => {
    assert.deepStrictEqual(members(TerritoryCodeEnum), {
      Arr: "arr",
      City: "com",
      CityGroup: "epci",
      Mobility: "aom",
      Region: "reg",
      District: "dep",
      Network: "reseau",
      Country: "country",
    });
    assert.deepStrictEqual(members(SeedTerritoryCodeEnum), {
      Arr: "arr",
      City: "com",
      CityGroup: "epci",
      Mobility: "aom",
      Id: "_id",
    });
  });

  it("export, storage and log enums", () => {
    assert.deepStrictEqual(members(ExportStatus), {
      PENDING: "pending",
      RUNNING: "running",
      UPLOADING: "uploading",
      UPLOADED: "uploaded",
      NOTIFY: "notify",
      SUCCESS: "success",
      FAILURE: "failure",
    });
    assert.deepStrictEqual(members(ExportTarget), {
      DATAGOUV: "datagouv",
      OPERATOR: "operator",
      TERRITORY: "territory",
    });
    assert.deepStrictEqual(members(ExportLogEvent), {
      CREATED: "created",
      CANCELLED: "cancelled",
      RUNNING: "running",
      SUCCESS: "success",
      FAILURE: "failure",
      SEND: "send",
      UPLOAD: "upload",
    });
    assert.deepStrictEqual(members(LogLevels), { INFO: "info", ERROR: "error", WARNING: "warning", DEBUG: "debug" });
    assert.deepStrictEqual(members(BucketName), { Export: "export", APDF: "appels-de-fonds" });
  });
});

const OPERATOR_UUIDS =
  "25a8774f-8708-4cf7-8527-446106b64a35,51dba52f-913c-47fe-a976-25a799374f7f,0b361f5b-4651-45f1-8f59-5952d5e745fd,668039e6-01e5-40ac-810e-4bee6acabfb1,0074c9d2-943a-408b-bce2-d9820526e866,41a087ae-ba23-4ea3-9046-4abe5bb3746a,67548415-486b-4299-a3e8-d2952c730845,0b3e40cd-5a7d-401b-825b-f49d074f7290,9d18e190-c845-4f4b-94a2-208052176de7,d35755fe-8f44-4db4-9387-53e8d8f43104,83d68f80-ddf0-4cbc-a5f4-bd6cbbb0a295,93920d91-2458-4f80-8fd3-a0b1de64b922,00e64a84-7b1d-40c9-8b09-94b2f0e3b55a,1dc68aa2-10a0-4ccb-9277-c5d5c3f83401,1291d134-2142-4ad0-921b-7413abc8898e,849dc1a8-5569-4e96-877a-34fcd1323982,10c5fbcc-08b5-490e-a2cc-8ee2890f0a80,31fcbd66-e27d-484b-8afb-d21bd5b01d8c,189e8a6f-19fc-4a8c-b8fc-c421ff54b4c5,87ee1541-1ffa-48f5-9824-ac9cb0cff80d,3d590de4-824e-4933-9234-b94bc6097d9e,59440576-6651-49bb-b8b8-211974aaf3a3,5ae9a895-87aa-42e5-a984-2ae8065d8bb0,35449f29-43a8-4df5-9cd0-7d1798d869fa,c7d32c81-4d3e-4e80-bfa5-a9afc79e95f5,c3ee7c45-aea0-413d-b47d-aa6e41bb003b,8d352aea-09ae-49b2-992d-71bcf8108efa,0ec26589-f3ee-41a0-a315-8084bbc9c16e,22a8b5ab-9083-43eb-92d8-528080e4b0cb,80a6ec0b-4a68-4a6c-bdea-8a808d3ee205,a86cfe29-dc0e-400e-aeab-d68670a70aef,259de1a1-945b-4dfe-88b4-19c7ade75301,7b5fa2b3-e6ed-452e-bfe2-32bc0f0fff53,86ca3013-125e-4a3f-b025-a1f83e3bb7a2,5d63065c-00b3-463c-b3be-83e9ad011ebd,0a9e5362-68f6-4c8c-9771-83c90f4638de,95cbccb7-55f9-4398-a0cf-476d37e71446,3416a47d-c656-4fa7-b12f-603fe9296f8d,db0a0617-c73a-4caa-80c3-efb0b23781e1,8e9dc5ae-967c-40cf-9268-7007170c4740,7836fa7c-3ce5-42d6-a637-e6cf045d3a2a,d0f41313-3424-4b89-8045-076e88177e7d";
