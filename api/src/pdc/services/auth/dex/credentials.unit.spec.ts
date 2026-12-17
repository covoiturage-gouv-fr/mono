import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { dexCredentials, dexCredentialsSpec } from "./credentials.ts";

const PEM = "-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----\n";

function tmp(content: string): string {
  const path = join(mkdtempSync(join(tmpdir(), "dex-")), "pem");
  writeFileSync(path, content);
  return path;
}

describe("dexCredentialsSpec", () => {
  it("is insecure by default", () => {
    assert.deepStrictEqual(dexCredentialsSpec({}), { tls: false });
    assert.deepStrictEqual(dexCredentialsSpec({ tls: false, ca: PEM }), { tls: false });
  });

  it("uses an inline CA", () => {
    assert.deepStrictEqual(dexCredentialsSpec({ tls: true, ca: PEM }), {
      tls: true,
      ca: Buffer.from(PEM),
      cert: undefined,
      key: undefined,
    });
  });

  it("uses system roots without CA", () => {
    assert.deepStrictEqual(dexCredentialsSpec({ tls: true }).tls, true);
    assert.deepStrictEqual((dexCredentialsSpec({ tls: true }) as { ca?: Buffer }).ca, undefined);
  });

  it("reads the CA from a file, the file wins over inline", () => {
    const spec = dexCredentialsSpec({ tls: true, ca: "inline", ca_path: tmp(PEM) });
    assert.deepStrictEqual((spec as { ca?: Buffer }).ca, Buffer.from(PEM));
  });

  it("enables mTLS with cert and key", () => {
    const spec = dexCredentialsSpec({ tls: true, cert: "c", key_path: tmp("k") });
    assert.deepStrictEqual(spec, { tls: true, ca: undefined, cert: Buffer.from("c"), key: Buffer.from("k") });
  });

  it("rejects a cert without key and a key without cert", () => {
    assertThrows(() => dexCredentialsSpec({ tls: true, cert: "c" }), Error, "together");
    assertThrows(() => dexCredentialsSpec({ tls: true, key: "k" }), Error, "together");
  });

  it("rejects an empty file", () => {
    assertThrows(() => dexCredentialsSpec({ tls: true, ca_path: tmp("") }), Error, "empty");
  });

  it("rejects an unreadable file without leaking content", () => {
    assertThrows(() => dexCredentialsSpec({ tls: true, ca_path: "/nonexistent/ca.pem" }), Error, "DEX_GRPC_CA_PATH");
  });
});

describe("dexCredentials", () => {
  it("builds insecure and secure channel credentials", async () => {
    assert.deepStrictEqual((await dexCredentials({}))._isSecure(), false);
    assert.deepStrictEqual((await dexCredentials({ tls: true }))._isSecure(), true);
  });
});
