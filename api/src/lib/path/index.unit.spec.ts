import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { basename, basePath, extname, join, parse } from "./index.ts";

describe("path", () => {
  it("basename / extname", () => {
    assertEquals(basename("/a/b/c.txt"), "c.txt");
    assertEquals(basename("/a/b/c.txt", ".txt"), "c");
    assertEquals(extname("/a/b/c.tar.gz"), ".gz");
    assertEquals(extname("/a/b/c"), "");
  });

  it("join normalise", () => {
    assertEquals(join("/a", "b", "..", "c"), "/a/c");
    assertEquals(join("a", "b"), "a/b");
    assertEquals(join("/a/", "/b"), "/a/b");
  });

  it("parse", () => {
    assertEquals(parse("/a/b/c.txt"), { root: "/", dir: "/a/b", base: "c.txt", ext: ".txt", name: "c" });
  });

  it("basePath : dossier src de l'api (préfixe file: toléré par les migrateurs)", () => {
    const here = new URL(import.meta.url).pathname;
    assertEquals(basePath().replace(/^file:/, ""), here.replace(/\/lib\/path\/index\.unit\.spec\.ts$/, ""));
    assertEquals(basePath().replace(/^file:/, "").endsWith("/api/src"), true);
  });
});
