import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ConfigInterfaceResolver } from "#/ilos/common/index.ts";
import { BucketName } from "./interfaces/BucketName.ts";
import { S3StorageProvider } from "./S3StorageProvider.ts";

// Runs against the compose S3 service (AWS_* env, buckets created by `just create_bucket`).
describe("S3StorageProvider (integration)", () => {
  const config = { get: (_k: string, fallback: unknown) => fallback } as unknown as ConfigInterfaceResolver;
  const provider = new S3StorageProvider(config);
  const folder = `it-${randomUUID()}`;
  const content = "id;libellé\n1;covoiturage été\n";
  let dir: string;
  let filepath: string;

  before(async () => {
    await provider.init();
    dir = await mkdtemp(join(tmpdir(), "s3-it-"));
    filepath = join(dir, "export.csv");
    await writeFile(filepath, content);
  });

  after(async () => {
    await rm(dir, { recursive: true, force: true });
  });

  it("uploads, lists and serves a presigned download", async () => {
    const key = await provider.upload(BucketName.Export, filepath, "été 2026 (v1).csv", folder);
    assert.deepStrictEqual(key, `${folder}/été 2026 (v1).csv`);

    const list = await provider.list(BucketName.Export, folder);
    assert.deepStrictEqual(list.map((o) => ({ key: o.key, size: o.size })), [{
      key,
      size: Buffer.byteLength(content),
    }]);

    const res = await fetch(await provider.getSignedUrl(BucketName.Export, key, 60));
    assert.deepStrictEqual(res.status, 200);
    assert.deepStrictEqual(await res.text(), content);
  });

  it("lists nothing for an unknown prefix", async () => {
    assert.deepStrictEqual(await provider.list(BucketName.Export, `${folder}-none`), []);
  });
});
