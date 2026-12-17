import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { hostname } from "node:os";
import { getHostName } from "./index.ts";

describe("lib/net getHostName", () => {
  it("returns the machine hostname", () => {
    assert.notDeepStrictEqual(getHostName(), "");
    assert.deepStrictEqual(getHostName(), hostname());
  });
});
