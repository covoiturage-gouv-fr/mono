import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { DenoPostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { TerritoryRepository } from "#/pdc/services/export/repositories/TerritoryRepository.ts";
import { TerritoryCodeEnum } from "#/pdc/services/policy/interfaces/index.ts";
import { TerritoryService } from "./TerritoryService.ts";

describe("TerritoryService: geoStringToObject", () => {
  const connection = new DenoPostgresConnection();
  const repository = new TerritoryRepository(connection);
  const service = new TerritoryService(repository);

  it("should return the correct result when no params are provided", () => {
    const result = service.geoStringToObject([]);
    assert.deepStrictEqual(result, null);
  });

  it("should return the correct result when geo param is empty", () => {
    const result = service.geoStringToObject([]);
    assert.deepStrictEqual(result, null);
  });

  it("should return the correct result when code is not in the TerritoryCodeEnum list", () => {
    const result = service.geoStringToObject(["invalid_code"]);
    assert.deepStrictEqual(result, null);
  });

  it("should return the correct result when geo param is an AOM", () => {
    const result = service.geoStringToObject(["aom:code"]);
    assert.deepStrictEqual(result, { [TerritoryCodeEnum.Mobility]: ["CODE"] });
  });

  it("should return the correct result when geo param is many AOM", () => {
    const result = service.geoStringToObject(["aom:codeA", "aom:codeB"]);
    assert.deepStrictEqual(result, { [TerritoryCodeEnum.Mobility]: ["CODEA", "CODEB"] });
  });

  it("should return the correct result when geo param is an AOM and a COM", () => {
    const result = service.geoStringToObject(["aom:code", "com:code"]);
    assert.deepStrictEqual(result, {
      [TerritoryCodeEnum.Mobility]: ["CODE"],
      [TerritoryCodeEnum.City]: ["CODE"],
    });
  });
});

describe("TerritoryService: mergeSelectors", () => {
  const connection = new DenoPostgresConnection();
  const repository = new TerritoryRepository(connection);
  const service = new TerritoryService(repository);

  it("should return the correct result when no params are provided", () => {
    const result = service.mergeSelectors([]);
    assert.deepStrictEqual(result, {});
  });

  it("should return the correct result when only one param is provided", () => {
    const result = service.mergeSelectors([
      { [TerritoryCodeEnum.City]: ["CODE"] },
    ]);
    assert.deepStrictEqual(result, { [TerritoryCodeEnum.City]: ["CODE"] });
  });

  it("should return the correct result when two params are provided", () => {
    const result = service.mergeSelectors([
      { [TerritoryCodeEnum.City]: ["CODEA"] },
      { [TerritoryCodeEnum.City]: ["CODEB"] },
    ]);
    assert.deepStrictEqual(result, { [TerritoryCodeEnum.City]: ["CODEA", "CODEB"] });
  });

  it("should return the correct result when two params are provided with the same code", () => {
    const result = service.mergeSelectors([
      { [TerritoryCodeEnum.City]: ["CODE"] },
      { [TerritoryCodeEnum.City]: ["CODE"] },
    ]);
    assert.deepStrictEqual(result, { [TerritoryCodeEnum.City]: ["CODE"] });
  });

  it("should return the correct result when two params are provided with the same code and different type", () => {
    const result = service.mergeSelectors([
      { [TerritoryCodeEnum.City]: ["CODEA"] },
      { [TerritoryCodeEnum.Mobility]: ["CODEB"] },
    ]);
    assert.deepStrictEqual(result, {
      [TerritoryCodeEnum.City]: ["CODEA"],
      [TerritoryCodeEnum.Mobility]: ["CODEB"],
    });
  });
});
