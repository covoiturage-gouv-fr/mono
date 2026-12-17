import assert from "node:assert/strict";
import { it } from "node:test";

import { objectidCustomFormat } from "./objectidCustomFormat.ts";

it("valid ObjectId", () => {
  const id = "5d07eabd57ce4d70ae6a8508";
  assert((objectidCustomFormat as (data: string) => boolean)(id));
});

it("valid ObjectId uppercase", () => {
  const id = "5d07eb19990207328440c338".toUpperCase();
  assert((objectidCustomFormat as (data: string) => boolean)(id));
});

it("too short", () => {
  const id = "5d07eb199902";
  assert.ok(!(objectidCustomFormat as (data: string) => boolean)(id));
});

it("too long", () => {
  const id = "5d07eabd57ce4d70ae6a8508d57ce4d7";
  assert.ok(!(objectidCustomFormat as (data: string) => boolean)(id));
});

it("wrong chars", () => {
  const id = "5d07eb1-.^0207328440c338";
  assert.ok(!(objectidCustomFormat as (data: string) => boolean)(id));
});
