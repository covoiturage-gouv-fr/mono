import assert from "node:assert/strict";
import { test } from "node:test";
import { checkEngines, dockerfileNodeVersion } from "./node-version.ts";

const digest = "@sha256:" + "a".repeat(64);
const stage = (v: string, name: string) => `FROM node:${v}-slim${digest} AS ${name}\nRUN true\n`;

test("dockerfileNodeVersion returns the version shared by all node stages", () => {
  assert.equal(dockerfileNodeVersion(stage("26.15.0", "deps") + stage("26.15.0", "runtime")), "26.15.0");
});

test("dockerfileNodeVersion fails when stages differ", () => {
  assert.throws(() => dockerfileNodeVersion(stage("26.15.0", "deps") + stage("26.15.1", "runtime")), /26\.15\.0.*26\.15\.1/);
});

test("dockerfileNodeVersion fails without a node stage", () => {
  assert.throws(() => dockerfileNodeVersion("FROM debian:12\n"), /node/);
});

test("dockerfileNodeVersion ignores non-node images", () => {
  assert.equal(dockerfileNodeVersion("FROM debian:12 AS x\n" + stage("26.15.0", "deps")), "26.15.0");
});

test("checkEngines accepts a lower bound at or below the Dockerfile version, same major", () => {
  assert.deepEqual(checkEngines(">=26.15.0 <27", "26.15.0"), []);
  assert.deepEqual(checkEngines(">=26.15.0 <27", "26.16.2"), []);
});

test("checkEngines rejects a lower bound above the Dockerfile version", () => {
  assert.equal(checkEngines(">=26.16.0 <27", "26.15.0").length, 1);
});

test("checkEngines rejects a different major", () => {
  assert.equal(checkEngines(">=26.15.0 <27", "27.0.0").length, 1);
});

test("checkEngines rejects an unparsable range", () => {
  assert.equal(checkEngines("^26", "26.15.0").length, 1);
});
