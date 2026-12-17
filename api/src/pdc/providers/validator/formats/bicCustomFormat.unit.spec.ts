import assert from "node:assert/strict";
import { it } from "node:test";
import { bicCustomFormat } from "./bicCustomFormat.ts";

it("valid BIC short string", () => {
  const bic = "ABNANL2A";
  assert((bicCustomFormat as (data: string) => boolean)(bic));
});

it("valid BIC padding X", () => {
  const bic = "ABNANL2AXXX";
  assert((bicCustomFormat as (data: string) => boolean)(bic));
});

it("invalid BIC too short", () => {
  const bic = "012345";
  assert.ok(!(bicCustomFormat as (data: string) => boolean)(bic));
});

it("invalid BIC too long", () => {
  const bic = "00331234567890";
  assert.ok(!(bicCustomFormat as (data: string) => boolean)(bic));
});
