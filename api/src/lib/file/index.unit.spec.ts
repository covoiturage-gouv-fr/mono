import { assertEquals, assertRejects, assertThrows } from "dep:assert";
import { afterEach, beforeEach, describe, it } from "dep:testing-bdd";
import { chmod, mkdir, mkdtemp, readFile as nodeReadFile, rm, stat as nodeStat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import process from "node:process";
import { join } from "node:path";
import { exists, read, readFile, readTextFile, remove, stat, write, writeSync } from "./index.ts";

describe("lib/file", () => {
  let dir: string;
  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), "rpc-file-spec-"));
  });
  afterEach(async () => {
    await chmod(dir, 0o700);
    await rm(dir, { recursive: true, force: true });
  });

  it("exists is false only for a missing path", async () => {
    const p = join(dir, "a.txt");
    assertEquals(await exists(p), false);
    await writeFile(p, "x");
    assertEquals(await exists(p), true);
  });

  it("exists rethrows errors other than not found", async () => {
    const locked = join(dir, "locked");
    await mkdir(locked);
    await writeFile(join(locked, "f"), "x");
    await chmod(locked, 0o000);
    try {
      if (process.getuid?.() === 0) return; // root bypasses permissions
      await assertRejects(() => exists(join(locked, "f")));
    } finally {
      await chmod(locked, 0o700);
    }
  });

  it("stat returns file size", async () => {
    const p = join(dir, "s.txt");
    await writeFile(p, "hello");
    assertEquals((await stat(p)).size, 5);
  });

  it("readFile and readTextFile return the content", async () => {
    const p = join(dir, "r.txt");
    await writeFile(p, "héllo");
    assertEquals(new TextDecoder().decode(await readFile(p)), "héllo");
    assertEquals(await readTextFile(p), "héllo");
  });

  it("readTextFile rejects on a missing file", async () => {
    await assertRejects(() => readTextFile(join(dir, "nope")));
  });

  it("read throws when the file is missing and streams the content otherwise", async () => {
    const p = join(dir, "stream.txt");
    await assertRejects(() => read(p), Error, "File not found");
    await writeFile(p, "abc");
    const f = await read(p);
    const chunks: Uint8Array[] = [];
    for await (const c of f.readable) chunks.push(c);
    assertEquals(new TextDecoder().decode(Buffer.concat(chunks)), "abc");
  });

  it("remove deletes a file and ignores a missing one", async () => {
    const p = join(dir, "d.txt");
    await writeFile(p, "x");
    await remove(p);
    assertEquals(await exists(p), false);
    await remove(p);
  });

  it("remove wraps errors other than not found", async () => {
    const sub = join(dir, "sub");
    await mkdir(sub);
    await writeFile(join(sub, "f"), "x");
    await assertRejects(() => remove(sub), Error, "Failed to remove file");
  });

  it("writeSync writes text with the given mode", async () => {
    const p = join(dir, "w.txt");
    writeSync(p, "secret", { mode: 0o600 });
    assertEquals(await nodeReadFile(p, "utf8"), "secret");
    assertEquals((await nodeStat(p)).mode & 0o777, 0o600);
  });

  it("writeSync appends when asked", async () => {
    const p = join(dir, "ap.txt");
    writeSync(p, "a");
    writeSync(p, "b", { append: true });
    assertEquals(await nodeReadFile(p, "utf8"), "ab");
  });

  it("writeSync applies the mode to an existing file", async () => {
    const p = join(dir, "pre.txt");
    await writeFile(p, "old", { mode: 0o644 });
    await chmod(p, 0o644);
    writeSync(p, "new", { mode: 0o600 });
    assertEquals((await nodeStat(p)).mode & 0o777, 0o600);
  });

  it("write creates then applies the mode to an existing file", async () => {
    const p = join(dir, "async.txt");
    await write(p, "a", { mode: 0o600 });
    assertEquals((await nodeStat(p)).mode & 0o777, 0o600);
    await chmod(p, 0o644);
    await write(p, "b", { mode: 0o600 });
    assertEquals(await nodeReadFile(p, "utf8"), "b");
    assertEquals((await nodeStat(p)).mode & 0o777, 0o600);
  });

  it("writeSync throws on an unwritable path", () => {
    assertThrows(() => writeSync(join(dir, "missing-dir", "f"), "x"));
  });
});
