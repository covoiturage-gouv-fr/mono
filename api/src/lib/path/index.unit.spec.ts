import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { basename, basePath, extname, join, parse } from "./index.ts";

describe("path", () => {
  it("basename / extname", () => {
    assert.deepStrictEqual(basename("/a/b/c.txt"), "c.txt");
    assert.deepStrictEqual(basename("/a/b/c.txt", ".txt"), "c");
    assert.deepStrictEqual(extname("/a/b/c.tar.gz"), ".gz");
    assert.deepStrictEqual(extname("/a/b/c"), "");
  });

  it("join normalise", () => {
    assert.deepStrictEqual(join("/a", "b", "..", "c"), "/a/c");
    assert.deepStrictEqual(join("a", "b"), "a/b");
    assert.deepStrictEqual(join("/a/", "/b"), "/a/b");
  });

  it("parse", () => {
    assert.deepStrictEqual(parse("/a/b/c.txt"), { root: "/", dir: "/a/b", base: "c.txt", ext: ".txt", name: "c" });
  });

  it("basePath : dossier src de l'api (préfixe file: toléré par les migrateurs)", () => {
    const here = new URL(import.meta.url).pathname;
    assert.deepStrictEqual(basePath().replace(/^file:/, ""), here.replace(/\/lib\/path\/index\.unit\.spec\.ts$/, ""));
    assert.deepStrictEqual(basePath().replace(/^file:/, "").endsWith("/api/src"), true);
  });
});
