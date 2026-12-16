import { assertEquals, assertThrows } from "dep:assert";
import { it } from "dep:testing-bdd";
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
  assertEquals(getBucketPrefix(), "");

  setEnv("AWS_BUCKET_PREFIX", "test");
  assertEquals(getBucketPrefix(), "test");
});

it("[getBucketEndpoint] no var, no prefix", () => {
  setEnv("AWS_BUCKET_PREFIX");
  setEnv("AWS_BUCKET_EXPORT_ENDPOINT");
  assertEquals(
    getBucketEndpoint("https://s3.test", BucketName.Export),
    "https://s3.test",
  );
});

it("[getBucketEndpoint] no var, with prefix", () => {
  setEnv("AWS_BUCKET_PREFIX", "url-prefix");
  setEnv("AWS_BUCKET_EXPORT_ENDPOINT");
  assertEquals(
    getBucketEndpoint("https://s3.test", BucketName.Export),
    "https://s3.test",
  );
});

it("[getBucketEndpoint] var override, no prefix", () => {
  setEnv("AWS_BUCKET_PREFIX");
  setEnv("AWS_BUCKET_EXPORT_ENDPOINT", "https://override-export.s3.test");
  assertEquals(
    getBucketEndpoint("https://s3.test", BucketName.Export),
    "https://override-export.s3.test",
  );
});

it("[getBucketName] no prefix", () => {
  setEnv("AWS_BUCKET_PREFIX");
  assertEquals(getBucketName(BucketName.Export), "export");
});

it("[getBucketName] prefix", () => {
  setEnv("AWS_BUCKET_PREFIX", "name-prefix");
  assertEquals(getBucketName(BucketName.Export), "name-prefix-export");
});

it("[getBucketEnvKey] replaces every dash", () => {
  assertEquals(getBucketEnvKey(BucketName.APDF), "APPELS_DE_FONDS");
  assertEquals(getBucketEnvKey(BucketName.Export), "EXPORT");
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
  assertEquals(getBucketCredentials(BucketName.APDF), {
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
  assertEquals(getBucketCredentials(BucketName.APDF), {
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
  assertEquals(e.message.includes("common-id") || e.message.includes("bucket-secret"), false);
  resetCredEnv();
});

it("[isPlainHttpRemote] flags http only for non-local hosts", () => {
  assertEquals(isPlainHttpRemote("http://s3.fr-par.scw.cloud"), true);
  assertEquals(isPlainHttpRemote("http://10.0.0.5:9000"), true);
  assertEquals(isPlainHttpRemote("https://s3.fr-par.scw.cloud"), false);
  assertEquals(isPlainHttpRemote("http://localhost:9000"), false);
  assertEquals(isPlainHttpRemote("http://127.0.0.1:9000"), false);
  assertEquals(isPlainHttpRemote("http://[::1]:9000"), false);
  assertEquals(isPlainHttpRemote("http://minioadmin:minioadmin@s3:9000"), false);
});
