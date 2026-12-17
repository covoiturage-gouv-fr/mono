import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, it } from "node:test";
import { assertStringIncludes } from "#/lib/test/assert.ts";
import { KernelInterfaceResolver } from "#/ilos/common/index.ts";
import type { Cursor } from "#/ilos/connection-postgres/index.ts";
import { APDFNameProvider } from "#/pdc/providers/storage/index.ts";
import excel from "exceljs";
import sinon from "sinon";
import { PolicyStatusEnum } from "../../../policy/contracts/common/interfaces/PolicyInterface.ts";
import type { UnboundedSlices } from "../../../policy/contracts/common/interfaces/Slices.ts";
import type { PolicyStatsInterface } from "../../contracts/interfaces/PolicySliceStatInterface.ts";
import type { CampaignSearchParamsInterface } from "../../interfaces/APDFRepositoryProviderInterface.ts";
import { DataRepositoryProvider } from "../DataRepositoryProvider.ts";
import { BuildExcel } from "./BuildExcel.ts";
import { SlicesWorksheetWriter } from "./SlicesWorksheetWriter.ts";
import { TripsWorksheetWriter } from "./TripsWorksheetWriter.ts";
import { wrapSlices } from "./wrapSlicesHelper.ts";

describe("BuildExcel", () => {
  let kernelStub: sinon.SinonStub;
  let getPolicyCursorStub: sinon.SinonStub;
  let policyStatsStub: sinon.SinonStub<
    [params: CampaignSearchParamsInterface, slices: UnboundedSlices | []],
    Promise<PolicyStatsInterface>
  >;
  let filenameStub: sinon.SinonStub;
  let filepathStub: sinon.SinonStub;
  let tripsWorkbookWriterStub: sinon.SinonStub;
  let slicesWorkbookWriterStub: sinon.SinonStub;
  let workbookWriterStub: sinon.SinonStub;
  let campaign = {
    _id: 458,
    name: "IDFM normal",
    territory_id: 0,
    description: "description",
    start_date: new Date("2022-01-01T00:00:00Z"),
    end_date: new Date("2022-02-01T00:00:00Z"),
    handler: "handler.js",
    status: PolicyStatusEnum.ACTIVE,
    incentive_sum: 4000,
    params: {
      slices: [
        { start: 2_000, end: 150_000 },
        { start: 15_000, end: 300_000 },
      ],
    },
  };
  const start_date = new Date("2022-01-01T00:00:00Z");
  const end_date = new Date("2022-02-01T00:00:00Z");
  const operator_id = 4;
  const filename = "APDF-idfm.xlsx";
  const filepath = "/tmp/APDF-idfm.xlsx";
  const workbookWriterMock = { commit: () => {} };
  const config = { tz: "Europe/Paris", booster_dates: new Set<string>(), extras: {} };
  const kernel = new (class extends KernelInterfaceResolver {})();
  const createSlicesSheetToWorkbook = new SlicesWorksheetWriter();
  const dataRepositoryProvider = new DataRepositoryProvider(null as never);
  const nameProvider = new APDFNameProvider();
  const streamDataToWorkbook = new TripsWorksheetWriter();
  const buildExcel = new BuildExcel(
    kernel,
    dataRepositoryProvider,
    streamDataToWorkbook,
    createSlicesSheetToWorkbook,
    nameProvider,
  );
  const cursorCallback: Cursor<unknown> = {
    read: async function* (_rowCount?: number) {
      // empty cursor — yields no batches
    },
    [Symbol.asyncDispose]: async () => {},
  };

  beforeEach(() => {
    workbookWriterStub = sinon
      .stub(BuildExcel, "initWorkbookWriter")
      .resolves(
        workbookWriterMock as excel.stream.xlsx.WorkbookWriter,
      );
    filenameStub = sinon.stub(nameProvider, "filename");
    filepathStub = sinon.stub(nameProvider, "filepath");
    kernelStub = sinon.stub(kernel, "call");
    tripsWorkbookWriterStub = sinon.stub(
      streamDataToWorkbook,
      "call",
    );
    getPolicyCursorStub = sinon.stub(
      dataRepositoryProvider,
      "getPolicyCursor",
    );
    policyStatsStub = sinon.stub(
      dataRepositoryProvider,
      "getPolicyStats",
    );
    slicesWorkbookWriterStub = sinon.stub(
      createSlicesSheetToWorkbook,
      "call",
    );
  });

  afterEach(() => {
    workbookWriterStub!.restore();
    filenameStub!.restore();
    filepathStub!.restore();
    kernelStub!.restore();
    tripsWorkbookWriterStub!.restore();
    getPolicyCursorStub!.restore();
    policyStatsStub.restore();
    slicesWorkbookWriterStub!.restore();
  });

  it("BuildExcel: should call stream data and create slice then return excel filepath", async () => {
    // Arrange
    getPolicyCursorStub!.returns(cursorCallback);
    filenameStub!.returns(filename);
    filepathStub!.returns(filepath);
    tripsWorkbookWriterStub!.resolves();
    kernelStub!.resolves(config);
    policyStatsStub?.resolves({
      total_count: 111,
      total_sum: 222_00,
      subsidized_count: 111,
      slices: [
        {
          count: 1,
          sum: 2_00,
          subsidized: 1_50,
          slice: { start: 0, end: 10_000 },
        },
      ],
    });

    // Act
    const { filename: fn, filepath: fp } = await buildExcel!.call(
      campaign!,
      start_date!,
      end_date!,
      operator_id!,
    );

    // Assert
    sinon.assert.calledOnceWithExactly(
      policyStatsStub!,
      {
        campaign_id: campaign._id,
        operator_id: operator_id,
        start_date: start_date,
        end_date: end_date,
        declared_siren: null,
      },
      wrapSlices(campaign.params.slices),
    );

    sinon.assert.calledOnceWithExactly(getPolicyCursorStub!, {
      campaign_id: campaign._id,
      operator_id: operator_id,
      start_date: start_date,
      end_date: end_date,
      declared_siren: null,
    });

    sinon.assert.calledOnceWithExactly(filenameStub!, {
      name: campaign!.name,
      campaign_id: campaign?._id,
      operator_id: operator_id,
      datetime: start_date,
      trips: 111,
      subsidized: 111,
      amount: 222_00,
    });

    sinon.assert.calledOnceWithExactly(
      tripsWorkbookWriterStub!,
      cursorCallback,
      config,
      workbookWriterMock,
    );
    sinon.assert.calledOnce(policyStatsStub!);
    sinon.assert.calledOnce(slicesWorkbookWriterStub!);
    assert.deepStrictEqual(filename, fn);
    assert.deepStrictEqual(filepath, fp);
  });

  it("BuildExcel: should call stream data and return filepath even if create slice error occurs", async () => {
    // Arrange
    getPolicyCursorStub!.returns(cursorCallback);
    filenameStub!.returns(filename);
    filepathStub!.returns(filepath);
    slicesWorkbookWriterStub!.rejects("Error while computing slices");
    kernelStub!.resolves(config);
    policyStatsStub?.resolves({
      total_count: 111,
      total_sum: 222_00,
      subsidized_count: 111,
      slices: [
        {
          count: 1,
          sum: 2_00,
          subsidized: 1_50,
          slice: { start: 0, end: 10_000 },
        },
      ],
    });

    // Act
    const { filename: fn, filepath: fp } = await buildExcel!.call(
      campaign!,
      start_date!,
      end_date!,
      operator_id!,
    );

    // Assert
    sinon.assert.calledOnceWithExactly(
      policyStatsStub!,
      {
        campaign_id: campaign._id,
        operator_id: operator_id,
        start_date: start_date,
        end_date: end_date,
        declared_siren: null,
      },
      wrapSlices(campaign.params.slices),
    );

    sinon.assert.calledOnceWithExactly(getPolicyCursorStub!, {
      campaign_id: campaign._id,
      operator_id: operator_id,
      start_date: start_date,
      end_date: end_date,
      declared_siren: null,
    });

    sinon.assert.calledOnceWithExactly(filenameStub!, {
      name: campaign!.name,
      campaign_id: campaign?._id,
      operator_id: operator_id,
      datetime: start_date,
      trips: 111,
      subsidized: 111,
      amount: 222_00,
    });

    sinon.assert.calledOnceWithExactly(
      tripsWorkbookWriterStub!,
      cursorCallback,
      config,
      workbookWriterMock,
    );
    sinon.assert.calledOnce(policyStatsStub!);
    sinon.assert.calledOnce(slicesWorkbookWriterStub!);
    assert.deepStrictEqual(filename, fn);
    assert.deepStrictEqual(filepath, fp);
  });

  it("BuildExcel: should call stream data and return excel filepath without slices", async () => {
    // Arrange
    campaign = { ...campaign!, params: { slices: [] } };

    getPolicyCursorStub!.returns(cursorCallback);
    filenameStub!.returns(filename);
    filepathStub!.returns(filepath);
    slicesWorkbookWriterStub!.rejects("Error while computing slices");
    kernelStub!.resolves(config);
    policyStatsStub?.resolves({
      total_count: 111,
      total_sum: 222_00,
      subsidized_count: 111,
      slices: [],
    });

    // Act
    const { filename: fn, filepath: fp } = await buildExcel!.call(
      campaign!,
      start_date!,
      end_date!,
      operator_id!,
    );

    // Assert
    sinon.assert.calledOnceWithExactly(
      policyStatsStub!,
      {
        campaign_id: campaign._id,
        operator_id: operator_id,
        start_date: start_date,
        end_date: end_date,
        declared_siren: null,
      },
      wrapSlices(campaign.params.slices),
    );

    sinon.assert.calledOnceWithExactly(getPolicyCursorStub!, {
      campaign_id: campaign._id,
      operator_id: operator_id,
      start_date: start_date,
      end_date: end_date,
      declared_siren: null,
    });

    sinon.assert.calledOnceWithExactly(filenameStub!, {
      name: campaign!.name,
      campaign_id: campaign?._id,
      operator_id: operator_id,
      datetime: start_date,
      trips: 111,
      subsidized: 111,
      amount: 222_00,
    });

    sinon.assert.calledOnceWithExactly(
      tripsWorkbookWriterStub!,
      cursorCallback,
      config,
      workbookWriterMock,
    );
    sinon.assert.calledOnce(policyStatsStub!);
    sinon.assert.notCalled(slicesWorkbookWriterStub!);
    assert.deepStrictEqual(filename, fn);
    assert.deepStrictEqual(filepath, fp);
  });

  it("BuildExcel: should reject instead of hanging when the file cannot be opened", async () => {
    workbookWriterStub.restore();
    getPolicyCursorStub.returns(cursorCallback);
    filenameStub.returns(filename);
    filepathStub.returns("/nonexistent-dir/APDF-idfm.xlsx");
    // l'erreur d'ouverture survient pendant l'écriture, avant commit()
    tripsWorkbookWriterStub.callsFake(() => new Promise((r) => setTimeout(r, 200)));
    kernelStub.resolves(config);
    policyStatsStub.resolves({ total_count: 0, total_sum: 0, subsidized_count: 0, slices: [] });

    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<string>((resolve) => {
      timer = setTimeout(() => resolve("HANG"), 3_000);
    });
    const outcome = await Promise.race([
      buildExcel.call(campaign, start_date, end_date, operator_id).then(() => "OK", (e: Error) => e.message),
      timeout,
    ]);
    clearTimeout(timer);

    assertStringIncludes(String(outcome), "ENOENT");
  });
});
