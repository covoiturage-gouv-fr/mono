import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { DEFAULT_DATE, parseFakeArgs } from "./args.ts";

describe("fake / args", () => {
  it("has defaults", () => {
    assert.deepStrictEqual(parseFakeArgs([]), {
      seed: "1",
      scale: "small",
      date: DEFAULT_DATE,
      reset: false,
      dex: false,
      allowHosts: [],
    });
  });

  it("reads every option", () => {
    assert.deepStrictEqual(
      parseFakeArgs([
        "--seed",
        "42",
        "--scale=large",
        "--date",
        "2026-06-01",
        "--reset",
        "--dex",
        "--allow-host",
        "a.example.org",
        "--allow-host",
        "b.example.org",
      ]),
      {
        seed: "42",
        scale: "large",
        date: "2026-06-01",
        reset: true,
        dex: true,
        allowHosts: ["a.example.org", "b.example.org"],
      },
    );
  });

  it("refuses bad values", () => {
    assertThrows(() => parseFakeArgs(["--scale", "huge"]), Error, "small, medium, large");
    assertThrows(() => parseFakeArgs(["--seed", ""]), Error, "--seed");
    assertThrows(() => parseFakeArgs(["--date", "2026-13-45"]), Error, "YYYY-MM-DD");
    assertThrows(() => parseFakeArgs(["--force"]), Error);
    assertThrows(() => parseFakeArgs(["extra"]), Error);
  });
});
