import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { sha256File } from "./sha256File.ts";

describe("sha256File", () => {
  let dir: string;
  let filepath: string;

  before(async () => {
    dir = await mkdtemp(join(tmpdir(), "sha256-spec-"));
    filepath = join(dir, "f.txt");
    await writeFile(filepath, "Welcome to Amazon S3.");
  });

  after(async () => {
    await rm(dir, { recursive: true, force: true });
  });

  it("hashes the file when its size matches", async () => {
    assert.deepStrictEqual(
      await sha256File(filepath, 21),
      "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072",
    );
  });

  it("fails when the file size changed since stat", async () => {
    await assertRejects(() => sha256File(filepath, 20), Error, "changed");
  });
});
