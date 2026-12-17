import assert from "node:assert/strict";
import { it } from "node:test";

import { rnaCustomFormat } from "./rnaCustomFormat.ts";

it("valid RNA", () => {
  const rna = "W802005251";
  assert((rnaCustomFormat as (data: string) => boolean)(rna));
});

it("too short", () => {
  const rna = "W12345";
  assert.ok(!(rnaCustomFormat as (data: string) => boolean)(rna));
});

it("too long", () => {
  const rna = "W00331234567890";
  assert.ok(!(rnaCustomFormat as (data: string) => boolean)(rna));
});
