import assert from "node:assert/strict";
import { it } from "node:test";
import { assertThrows } from "@/lib/test/assert.ts";
import { setEnv } from "@/lib/env/index.ts";
import { BucketName } from "../interfaces/BucketName.ts";
import {
  getBucketCredentials,
  getBucketEndpoint,
  getBucketEnvKey,
  getBucketName,
  getBucketPrefix,
  isPlainHttpRemote,
} from "./buckets.ts";

it("[getBucketPrefix] returns AWS_BUCKET_PREFIX or empty", () => {
  setEnv("AWS_BUCKET_PREFIX", "");
  assert.deepStrictEqual(getBucketPrefix(), "");

  setEnv("AWS_BUCKET_PREFIX", "test");
  assert.deepStrictEqual(getBucketPrefix(), "test");
});

it("[getBucketEndpoint] no var, no prefix", () => {
  setEnv("AWS_BUCKET_PREFIX");
  setEnv("AWS_BUCKET_EXPORT_ENDPOINT");
  assert.deepStrictEqual(
    getBucketEndpoint("https://s3.test", BucketName.Export),
    "https://s3.test",
  );
});

it("[getBucketEndpoint] no var, with prefix", () => {
  setEnv("AWS_BUCKET_PREFIX", "url-prefix");
  setEnv("AWS_BUCKET_EXPORT_ENDPOINT");
  assert.deepStrictEqual(
    getBucketEndpoint("https://s3.test", BucketName.Export),
    "https://s3.test",
  );
});

it("[getBucketEndpoint] var override, no prefix", () => {
  setEnv("AWS_BUCKET_PREFIX");
  setEnv("AWS_BUCKET_EXPORT_ENDPOINT", "https://override-export.s3.test");
  assert.deepStrictEqual(
    getBucketEndpoint("https://s3.test", BucketName.Export),
    "https://override-export.s3.test",
  );
});

it("[getBucketName] no prefix", () => {
  setEnv("AWS_BUCKET_PREFIX");
  assert.deepStrictEqual(getBucketName(BucketName.Export), "export");
});

it("[getBucketName] prefix", () => {
  setEnv("AWS_BUCKET_PREFIX", "name-prefix");
  assert.deepStrictEqual(getBucketName(BucketName.Export), "name-prefix-export");
});

it("[getBucketEnvKey] replaces every dash", () => {
  assert.deepStrictEqual(getBucketEnvKey(BucketName.APDF), "APPELS_DE_FONDS");
  assert.deepStrictEqual(getBucketEnvKey(BucketName.Export), "EXPORT");
});

const credEnv = [
  "AWS_ACCESS_KEY_ID",
  "AWS_SECRET_ACCESS_KEY",
  "AWS_BUCKET_APPELS_DE_FONDS_ACCESS_KEY_ID",
  "AWS_BUCKET_APPELS_DE_FONDS_SECRET_ACCESS_KEY",
];
const resetCredEnv = () => credEnv.forEach((k) => setEnv(k));

it("[getBucketCredentials] complete bucket pair", () => {
  resetCredEnv();
  setEnv("AWS_ACCESS_KEY_ID", "common-id");
  setEnv("AWS_SECRET_ACCESS_KEY", "common-secret");
  setEnv("AWS_BUCKET_APPELS_DE_FONDS_ACCESS_KEY_ID", "bucket-id");
  setEnv("AWS_BUCKET_APPELS_DE_FONDS_SECRET_ACCESS_KEY", "bucket-secret");
  assert.deepStrictEqual(getBucketCredentials(BucketName.APDF), {
    accessKey: "bucket-id",
    secretKey: "bucket-secret",
    source: "bucket",
  });
  resetCredEnv();
});

it("[getBucketCredentials] incomplete bucket pair falls back to common pair", () => {
  resetCredEnv();
  setEnv("AWS_ACCESS_KEY_ID", "common-id");
  setEnv("AWS_SECRET_ACCESS_KEY", "common-secret");
  setEnv("AWS_BUCKET_APPELS_DE_FONDS_ACCESS_KEY_ID", "bucket-id");
  assert.deepStrictEqual(getBucketCredentials(BucketName.APDF), {
    accessKey: "common-id",
    secretKey: "common-secret",
    source: "commun",
  });
  resetCredEnv();
});

it("[getBucketCredentials] no complete pair throws without leaking values", () => {
  resetCredEnv();
  setEnv("AWS_ACCESS_KEY_ID", "common-id");
  setEnv("AWS_BUCKET_APPELS_DE_FONDS_SECRET_ACCESS_KEY", "bucket-secret");
  const e = assertThrows(() => getBucketCredentials(BucketName.APDF), Error, BucketName.APDF);
  assert.deepStrictEqual(e.message.includes("common-id") || e.message.includes("bucket-secret"), false);
  resetCredEnv();
});

it("[isPlainHttpRemote] flags http only for non-local hosts", () => {
  assert.deepStrictEqual(isPlainHttpRemote("http://s3.fr-par.scw.cloud"), true);
  assert.deepStrictEqual(isPlainHttpRemote("http://10.0.0.5:9000"), true);
  assert.deepStrictEqual(isPlainHttpRemote("https://s3.fr-par.scw.cloud"), false);
  assert.deepStrictEqual(isPlainHttpRemote("http://localhost:9000"), false);
  assert.deepStrictEqual(isPlainHttpRemote("http://127.0.0.1:9000"), false);
  assert.deepStrictEqual(isPlainHttpRemote("http://[::1]:9000"), false);
  assert.deepStrictEqual(isPlainHttpRemote("http://minioadmin:minioadmin@s3:9000"), false);
});
