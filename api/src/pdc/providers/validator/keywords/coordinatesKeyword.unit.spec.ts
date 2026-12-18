import assert from "node:assert/strict";
import { it } from "node:test";
import { coordinatesKeyword } from "./coordinatesKeyword.ts";

type Compile = (schema: string) => (data: number) => boolean;

function test(input: { lat: number; lon: number }, expected: boolean) {
  return () => {
    const latResult = (coordinatesKeyword as unknown as { compile: Compile }).compile("lat")(input.lat);
    const lonResult = (coordinatesKeyword as unknown as { compile: Compile }).compile("lon")(input.lon);
    assert.deepStrictEqual(latResult && lonResult, expected);
  };
}

it("valid lon and lat integer", test({ lon: 10, lat: 10 }, true));
it(
  "valid lon and lat decimals",
  test({
    lon: 1.12321373,
    lat: -45.1233312333333,
  }, true),
);
it("out of bounds lon 1", test({ lon: 181, lat: 10 }, false));
it("out of bounds lon 2", test({ lon: -181, lat: 10 }, false));
it("out of bounds lat 1", test({ lon: 123, lat: 91 }, false));
it("out of bounds lat 2", test({ lon: 123, lat: -91 }, false));
it("out of bounds lon and lat", test({ lon: 1000, lat: 1000 }, false));
it("valid lon and lat close to zero (exponential notation)", test({ lon: 1e-7, lat: -5e-7 }, true));
it("valid lon and lat at the bounds", test({ lon: -180, lat: 90 }, true));
it("valid lon and lat with many decimals", test({ lon: 2.123456789012345, lat: 48.123456789012345 }, true));
it("NaN refused", test({ lon: NaN, lat: 10 }, false));
it("Infinity refused", test({ lon: 10, lat: Infinity }, false));
