import { assertEquals, assertRejects } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { createHash, createSignatory, sha1sum, sha256sum, shaSum } from "@/lib/crypto/index.ts";
import { createHash as nodeCreateHash, createSign as nodeCreateSign } from "node:crypto";
import { Buffer } from "node:buffer";
import { getTmpDir, remove, writeSync } from "@/lib/file/index.ts";

describe("crypto:sha256sum", () => {
  const str = "Hello World!";
  const sha = "7f83b1657ff1fc53b92dc18148a1d65dfc2d4b1fa3d677284addd200126d9069";

  it("should return the correct hash from ReadableStream", async () => {
    const bytes = new TextEncoder().encode(str);
    const stream = ReadableStream.from<Uint8Array>([bytes]);
    assertEquals(await sha256sum(stream), sha);
  });

  it("should return the correct hash from filepath", async () => {
    const path = getTmpDir() + "/hello.txt";
    writeSync(path, str, { create: true });
    assertEquals(await sha256sum(path), sha);
    await remove(path);
  });
});

describe("crypto:shaSum", () => {
  const str = "Hello World!";

  it("SHA-1 depuis un flux et un fichier", async () => {
    const sha1 = "2ef7bde608ce5404e97d5f042f95f89f1c232871";
    assertEquals(await sha1sum(ReadableStream.from<Uint8Array>([new TextEncoder().encode(str)])), sha1);
    const path = getTmpDir() + "/hello-sha1.txt";
    writeSync(path, str, { create: true });
    assertEquals(await sha1sum(path), sha1);
    await remove(path);
  });

  it("flux en plusieurs morceaux", async () => {
    const enc = new TextEncoder();
    const stream = ReadableStream.from<Uint8Array>([enc.encode("Hello "), enc.encode("World!")]);
    assertEquals(await sha256sum(stream), "7f83b1657ff1fc53b92dc18148a1d65dfc2d4b1fa3d677284addd200126d9069");
  });

  it("SHA-512 explicite", async () => {
    const expected = nodeCreateHash("sha512").update(str).digest("hex");
    assertEquals(await shaSum(ReadableStream.from<Uint8Array>([new TextEncoder().encode(str)]), "SHA-512"), expected);
  });

  it("fichier introuvable", async () => {
    await assertRejects(() => sha256sum("/tmp/does-not-exist-" + crypto.randomUUID()), Error, "File not found");
  });
});

describe("crypto:createHash", () => {
  it("SHA-256 hexadécimal d'une chaîne", async () => {
    assertEquals(await createHash("Hello World!"), "7f83b1657ff1fc53b92dc18148a1d65dfc2d4b1fa3d677284addd200126d9069");
    assertEquals(await createHash("é"), nodeCreateHash("sha256").update("é").digest("hex"));
  });
});

describe("crypto:createSignatory", () => {
  const toPem = (der: ArrayBuffer, crlf = false) => {
    const nl = crlf ? "\r\n" : "\n";
    const b64 = Buffer.from(der).toString("base64").replace(/.{64}/g, `$&${nl}`);
    return `-----BEGIN PRIVATE KEY-----${nl}${b64}${nl}-----END PRIVATE KEY-----${nl}`;
  };

  it("signature RSASSA-PKCS1-v1_5 SHA-512 en base64, identique à node:crypto", async () => {
    const pair = await crypto.subtle.generateKey(
      { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-512" },
      true,
      ["sign", "verify"],
    );
    const pkcs8 = await crypto.subtle.exportKey("pkcs8", pair.privateKey);
    const message = "payload é 123";

    for (const pem of [toPem(pkcs8), toPem(pkcs8, true)]) {
      const signature = await (await createSignatory(pem))(message);
      const expected = nodeCreateSign("RSA-SHA512").update(message).sign(
        { key: Buffer.from(pkcs8), format: "der", type: "pkcs8" },
        "base64",
      );
      assertEquals(signature, expected);
      assertEquals(
        await crypto.subtle.verify(
          "RSASSA-PKCS1-v1_5",
          pair.publicKey,
          Buffer.from(signature, "base64"),
          new TextEncoder().encode(message),
        ),
        true,
      );
    }
  });

  it("refuse une clé non RSA", async () => {
    const { privateKey } = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign"]);
    const pem = toPem(await crypto.subtle.exportKey("pkcs8", privateKey));
    await assertRejects(() => createSignatory(pem));
  });
});
