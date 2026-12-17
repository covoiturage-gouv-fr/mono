import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "@/lib/test/assert.ts";
import { createHash, sha1sum, sha256sum, shaSum } from "@/lib/crypto/index.ts";
import { createHash as nodeCreateHash } from "node:crypto";
import { getTmpDir, remove, writeSync } from "@/lib/file/index.ts";

describe("crypto:sha256sum", () => {
  const str = "Hello World!";
  const sha = "7f83b1657ff1fc53b92dc18148a1d65dfc2d4b1fa3d677284addd200126d9069";

  it("should return the correct hash from ReadableStream", async () => {
    const bytes = new TextEncoder().encode(str);
    const stream = ReadableStream.from<Uint8Array>([bytes]);
    assert.deepStrictEqual(await sha256sum(stream), sha);
  });

  it("should return the correct hash from filepath", async () => {
    const path = getTmpDir() + "/hello.txt";
    writeSync(path, str);
    assert.deepStrictEqual(await sha256sum(path), sha);
    await remove(path);
  });
});

describe("crypto:shaSum", () => {
  const str = "Hello World!";

  it("SHA-1 depuis un flux et un fichier", async () => {
    const sha1 = "2ef7bde608ce5404e97d5f042f95f89f1c232871";
    assert.deepStrictEqual(await sha1sum(ReadableStream.from<Uint8Array>([new TextEncoder().encode(str)])), sha1);
    const path = getTmpDir() + "/hello-sha1.txt";
    writeSync(path, str);
    assert.deepStrictEqual(await sha1sum(path), sha1);
    await remove(path);
  });

  it("flux en plusieurs morceaux", async () => {
    const enc = new TextEncoder();
    const stream = ReadableStream.from<Uint8Array>([enc.encode("Hello "), enc.encode("World!")]);
    assert.deepStrictEqual(await sha256sum(stream), "7f83b1657ff1fc53b92dc18148a1d65dfc2d4b1fa3d677284addd200126d9069");
  });

  it("SHA-512 explicite", async () => {
    const expected = nodeCreateHash("sha512").update(str).digest("hex");
    assert.deepStrictEqual(
      await shaSum(ReadableStream.from<Uint8Array>([new TextEncoder().encode(str)]), "SHA-512"),
      expected,
    );
  });

  it("fichier introuvable", async () => {
    await assertRejects(() => sha256sum("/tmp/does-not-exist-" + crypto.randomUUID()), Error, "File not found");
  });
});

describe("crypto:createHash", () => {
  it("SHA-256 hexadécimal d'une chaîne", async () => {
    assert.deepStrictEqual(
      await createHash("Hello World!"),
      "7f83b1657ff1fc53b92dc18148a1d65dfc2d4b1fa3d677284addd200126d9069",
    );
    assert.deepStrictEqual(await createHash("é"), nodeCreateHash("sha256").update("é").digest("hex"));
  });
});
