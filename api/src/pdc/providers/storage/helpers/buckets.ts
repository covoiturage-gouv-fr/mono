import { env, env_or_fail } from "#/lib/env/index.ts";
import { basename, extname } from "#/lib/path/index.ts";
import { BucketName } from "../interfaces/BucketName.ts";

export function getBucketPrefix(): string {
  return env_or_fail("AWS_BUCKET_PREFIX", "");
}

export function getBucketName(bucket: BucketName, prefix?: string): string {
  // bucketPrefix is used to namespace all buckets.
  // It is different than 'Prefix' (named folder here)
  // which is used to filter a list of objects and can be used to mock folders.
  const bucketPrefix = prefix ?? getBucketPrefix();

  return bucketPrefix.length ? `${bucketPrefix}-${bucket}` : bucket;
}

export function getBucketEnvKey(bucket: BucketName): string {
  return bucket.toUpperCase().replaceAll("-", "_");
}

export type BucketCredentials = { accessKey: string; secretKey: string; source: "bucket" | "commun" };

// Per-bucket pair first, then the shared pair (transition); never mix the two pairs.
export function getBucketCredentials(bucket: BucketName): BucketCredentials {
  const key = getBucketEnvKey(bucket);
  const pairs: [BucketCredentials["source"], string, string][] = [
    ["bucket", `AWS_BUCKET_${key}_ACCESS_KEY_ID`, `AWS_BUCKET_${key}_SECRET_ACCESS_KEY`],
    ["commun", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"],
  ];
  for (const [source, accessVar, secretVar] of pairs) {
    const accessKey = env(accessVar);
    const secretKey = env(secretVar);
    if (accessKey && secretKey) {
      return { accessKey, secretKey, source };
    }
  }
  throw new Error(`No complete S3 credentials pair for bucket '${bucket}'`);
}

export function getBucketEndpoint(
  endpoint: string,
  bucket: BucketName,
): string {
  const override = env_or_fail(`AWS_BUCKET_${getBucketEnvKey(bucket)}_ENDPOINT`, "");

  // Force the bucket endpoint with an environment variable.
  // The endpoint does not include the bucket name in the hostname.
  if (override !== "") {
    return override;
  }

  // inject the bucket name into the URL
  return endpoint;
}

export function filenameFromPath(filepath: string): string {
  const ext = extname(filepath);
  return (basename(filepath)
    .replace(ext, "")
    .replace(/[^a-z0-9_-]/g, "") + ext);
}

const LOCAL_HOSTS = ["localhost", "127.0.0.1", "[::1]"];

// Dotless hostnames are compose services.
export function isPlainHttpRemote(endpoint: string): boolean {
  const { protocol, hostname } = new URL(endpoint);
  return protocol === "http:" && !LOCAL_HOSTS.includes(hostname) && hostname.includes(".");
}
