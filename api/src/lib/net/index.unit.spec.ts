import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { stripIpv6Brackets } from "./index.ts";

describe("stripIpv6Brackets", () => {
  it("returns a bare IPv6 literal from a WHATWG URL hostname", () => {
    assert.deepStrictEqual(stripIpv6Brackets(new URL("postgres://u@[2001:db8::1]:5432/db").hostname), "2001:db8::1");
  });

  it("leaves a DNS name untouched", () => {
    assert.deepStrictEqual(stripIpv6Brackets("postgres"), "postgres");
  });
});
