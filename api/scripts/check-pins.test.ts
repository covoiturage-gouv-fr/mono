import assert from "node:assert/strict";
import { test } from "node:test";
import { comparePins, stripJsonComments } from "./check-pins.ts";

test("stripJsonComments removes line and block comments, keeps URLs in strings", () => {
  const src = `{
    // line comment
    "a": "https://x.y/z", /* block */
    "b": "c//d" // trailing
  }`;
  assert.deepEqual(JSON.parse(stripJsonComments(src)), { a: "https://x.y/z", b: "c//d" });
});

test("stripJsonComments handles escaped quotes in strings", () => {
  assert.deepEqual(JSON.parse(stripJsonComments(String.raw`{"a": "q\"//x"} // c`)), { a: 'q"//x' });
});

test("comparePins returns no error when pins match", () => {
  const pkg = { dependencies: { pg: "8.23.1" }, devDependencies: { sinon: "22.1.0" } };
  const imports = { pg: "npm:pg@8.23.1", sinon: "npm:sinon@22.1.0" };
  assert.deepEqual(comparePins(pkg, imports), []);
});

test("comparePins reports a version mismatch", () => {
  const errors = comparePins({ dependencies: { pg: "8.23.2" } }, { pg: "npm:pg@8.23.1" });
  assert.equal(errors.length, 1);
  assert.match(errors[0], /pg.*8\.23\.2.*8\.23\.1/);
});

test("comparePins handles scoped packages and subpath imports", () => {
  const pkg = { dependencies: { "@turf/distance": "7.4.0", "date-fns": "4.4.0" } };
  const imports = {
    "@turf/distance": "npm:@turf/distance@7.4.0",
    "date-fns": "npm:date-fns@4.4.0",
    "date-fns/locale": "npm:date-fns@4.4.0/locale",
  };
  assert.deepEqual(comparePins(pkg, imports), []);
});

test("comparePins reports a runtime dependency absent from deno.jsonc", () => {
  const errors = comparePins({ dependencies: { pg: "8.23.1" } }, {});
  assert.equal(errors.length, 1);
  assert.match(errors[0], /pg/);
});

test("comparePins ignores dev-only packages absent from deno.jsonc", () => {
  assert.deepEqual(comparePins({ devDependencies: { typescript: "7.0.2" } }, {}), []);
});

test("comparePins reports a mismatch on a subpath import", () => {
  const errors = comparePins(
    { dependencies: { "date-fns": "4.4.0" } },
    { "date-fns": "npm:date-fns@4.4.0", "date-fns/locale": "npm:date-fns@4.5.0/locale" },
  );
  assert.equal(errors.length, 1);
});

test("comparePins reports a non-exact pin", () => {
  const errors = comparePins({ dependencies: { pg: "^8.23.1" } }, { pg: "npm:pg@8.23.1" });
  assert.equal(errors.length, 1);
});
