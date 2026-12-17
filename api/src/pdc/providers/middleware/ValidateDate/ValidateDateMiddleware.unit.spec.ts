import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { type ContextType, InvalidParamsException, type ParamsType } from "#/ilos/common/index.ts";

import { ValidateDateMiddleware, type ValidateDateMiddlewareParams } from "./ValidateDateMiddleware.ts";

async function process(
  middlewareParams: ValidateDateMiddlewareParams,
  callParams: ParamsType = {
    date: {
      start: new Date("2020-06-01"),
      end: new Date("2020-12-01"),
    },
  },
) {
  const context: ContextType = {
    call: {
      user: {},
    },
    channel: {
      service: "",
    },
  };

  const middleware = new ValidateDateMiddleware();
  const next = async (params: ParamsType, context: ContextType) => ({ params, context });
  return middleware.process(callParams, context, next, middlewareParams);
}

it("Middleware ValidateDate: should throw if start > end", async () => {
  const middlewareParams = {
    startPath: "date.start",
    endPath: "date.end",
    minStart: () => new Date(),
    maxEnd: () => new Date(),
    applyDefault: true,
  };

  const callParams = {
    date: {
      start: new Date("2021-01-01"),
      end: new Date("2020-01-01"),
    },
  };

  await assertRejects(
    async () => process(middlewareParams, callParams),
    "Start should be before end",
  );
});

it("Middleware ValidateDate: should throw if start < minstart", async () => {
  const middlewareParams = {
    startPath: "date.start",
    endPath: "date.end",
    minStart: () => new Date("2021-01-01"),
    maxEnd: () => new Date("2021-02-01"),
    applyDefault: true,
  };
  await assertRejects(
    async () => process(middlewareParams),
    `Start should be after ${middlewareParams.minStart().toDateString()}`,
  );
});

it("Middleware ValidateDate: should throw if start not exist with minStart", async () => {
  const middlewareParams = {
    startPath: "date.wrongstart",
    endPath: "date.end",
    minStart: () => new Date("2019-01-01"),
    maxEnd: () => new Date("2021-02-01"),
    applyDefault: false,
  };
  await assertRejects(
    async () => process(middlewareParams),
    `Start should be after ${middlewareParams.minStart().toDateString()}`,
  );
});

it("Middleware ValidateDate: should throw if end > maxEnd", async () => {
  const middlewareParams = {
    startPath: "date.start",
    endPath: "date.end",
    minStart: () => new Date("2019-01-01"),
    maxEnd: () => new Date("2020-02-01"),
    applyDefault: true,
  };
  await assertRejects(
    async () => process(middlewareParams),
    `End should be before ${middlewareParams.maxEnd().toDateString()}`,
  );
});

it("Middleware ValidateDate: should throw if end not exist with maxEnd", async () => {
  const middlewareParams = {
    startPath: "date.start",
    endPath: "date.wrongend",
    minStart: () => new Date("2019-01-01"),
    maxEnd: () => new Date("2021-02-01"),
    applyDefault: false,
  };

  await assertRejects(
    async () => process(middlewareParams),
    `End should be before ${middlewareParams.maxEnd().toDateString()}`,
  );
});

it("Middleware ValidateDate: should apply default if start missing", async () => {
  const middlewareParams = {
    startPath: "date.start",
    endPath: "date.end",
    minStart: () => new Date("2019-01-01"),
    maxEnd: () => new Date("2021-02-01"),
    applyDefault: true,
  };

  const callParams: { date: { start?: Date; end?: Date } } = {
    date: {
      end: new Date("2020-01-01"),
    },
  };

  const result = await process(middlewareParams, callParams);
  assert.deepStrictEqual(
    result.params.date.start.toDateString(),
    middlewareParams.minStart().toDateString(),
  );
  assert.deepStrictEqual(
    callParams.date.start?.toDateString(),
    middlewareParams.minStart().toDateString(),
  );
});

it("Middleware ValidateDate: should apply default if end missing", async () => {
  const middlewareParams = {
    startPath: "date.start",
    endPath: "date.end",
    minStart: () => new Date("2019-01-01"),
    maxEnd: () => new Date("2021-02-01"),
    applyDefault: true,
  };

  const callParams: { date: { start?: Date; end?: Date } } = {
    date: {
      start: new Date("2020-01-01"),
    },
  };

  const result = await process(middlewareParams, callParams);
  assert.deepStrictEqual(
    result.params.date.end.toDateString(),
    middlewareParams.maxEnd().toDateString(),
  );
  assert.deepStrictEqual(
    callParams.date.end?.toDateString(),
    middlewareParams.maxEnd().toDateString(),
  );
});

describe("Middleware ValidateDate: chaînes ISO reçues en JSON", () => {
  const middlewareParams = {
    startPath: "start_at",
    endPath: "end_at",
    minStart: () => new Date("2024-06-01T00:00:00Z"),
    maxEnd: () => new Date("2024-12-01T00:00:00Z"),
  };

  it("refuse un début antérieur à la borne, quel que soit le décalage horaire", async () => {
    for (const start_at of ["2024-01-01T00:00:00Z", "2024-01-01T00:00:00+02:00", "2024-01-01T00:00:00-05:00"]) {
      await assertRejects(
        async () => process(middlewareParams, { start_at, end_at: "2024-07-01T00:00:00Z" }),
        InvalidParamsException,
      );
    }
  });

  it("refuse une fin postérieure à la borne", async () => {
    await assertRejects(
      async () => process(middlewareParams, { start_at: "2024-07-01T00:00:00Z", end_at: "2025-01-01T00:00:00+01:00" }),
      InvalidParamsException,
    );
  });

  it("refuse un début postérieur à la fin, décalages horaires compris", async () => {
    await assertRejects(
      async () => process(middlewareParams, { start_at: "2024-07-01T00:30:00Z", end_at: "2024-07-01T02:00:00+02:00" }),
      InvalidParamsException,
    );
  });

  it("accepte un début égal à la fin", async () => {
    await process(middlewareParams, { start_at: "2024-07-01T00:00:00Z", end_at: "2024-07-01T02:00:00+02:00" });
  });
});
