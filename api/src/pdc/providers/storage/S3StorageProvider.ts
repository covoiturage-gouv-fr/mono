import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import {
  ConfigInterfaceResolver,
  provider,
  type ProviderInterface,
  ServiceUnavailableException,
} from "../../../ilos/common/index.ts";
import { env_or_fail_unless_shadow, isShadowEnv } from "#/lib/env/hardened.ts";
import { env_or_fail } from "../../../lib/env/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { filenameFromPath, getBucketCredentials, getBucketName, isPlainHttpRemote } from "./helpers/buckets.ts";
import { sha256File } from "./helpers/sha256File.ts";
import type { S3ObjectList } from "./index.ts";
import { BucketName } from "./interfaces/BucketName.ts";
import { S3Client } from "./s3/S3Client.ts";

const log = taggedLogger("[s3]");

export class S3StorageProvider implements ProviderInterface {
  static readonly ilos = provider();
  static readonly inject = [ConfigInterfaceResolver] as const;

  protected config: ConfigInterfaceResolver;
  private s3Instances: Map<BucketName, S3Client> = new Map();
  private endpoint: string | undefined;
  private region: string | undefined;

  public static readonly SEVEN_DAY: number = 7 * 86400;
  public static readonly TEN_MINUTES: number = 600;

  constructor(config: ConfigInterfaceResolver) {
    this.config = config;
  }

  async init(): Promise<void> {
    this.endpoint = env_or_fail_unless_shadow("AWS_ENDPOINT");
    if (!this.endpoint && isShadowEnv()) {
      log.warn("not configured (shadow)");
      return;
    }
    this.region = env_or_fail("AWS_REGION");
    if (isPlainHttpRemote(this.endpoint)) {
      log.warn("plain http endpoint", { host: new URL(this.endpoint).hostname });
    }

    // Create s3 instances for all buckets in the BucketName list
    this.s3Instances.set(BucketName.APDF, this.createInstance(BucketName.APDF));
    this.s3Instances.set(BucketName.Export, this.createInstance(BucketName.Export));
  }

  protected createInstance(bucket: BucketName): S3Client {
    if (!this.endpoint || !this.region) {
      throw new Error("Missing endpoint or region in bucket configuration");
    }
    const { accessKey, secretKey, source } = getBucketCredentials(bucket);
    log.info("credentials", { bucket, source, access_key: accessKey.slice(0, 8) });
    return new S3Client({ endpoint: this.endpoint, region: this.region, accessKey, secretKey });
  }

  protected client(bucket: BucketName): S3Client | undefined {
    if (!this.s3Instances.size && this.endpoint === "") throw new ServiceUnavailableException("S3 non configuré");
    return this.s3Instances.get(bucket);
  }

  async list(bucket: BucketName, folder?: string): Promise<S3ObjectList> {
    const client = this.client(bucket);
    if (!client) {
      throw new Error(`Failed to create a client for the bucket: ${bucket}`);
    }

    const bucketName = getBucketName(bucket);
    log.debug("list", { bucket: bucketName, key: folder });

    const result = [];
    for await (const r of client.listObjects(bucketName, folder)) {
      result.push(r);
    }
    return result;
  }

  async upload(
    bucket: BucketName,
    filepath: string,
    filename?: string,
    folder?: string,
    _options: Record<string, unknown> = {},
  ): Promise<string> {
    const { size } = await stat(filepath);
    const client = this.client(bucket);
    if (!client) {
      throw new Error("Failed to create a client for the bucket");
    }
    let key = filename ?? filenameFromPath(filepath);

    if (folder) {
      key = `${folder}/${key}`;
    }

    const bucketName = getBucketName(bucket);

    try {
      const sha256 = await sha256File(filepath, size);
      await client.putObject(bucketName, key, { stream: createReadStream(filepath), size, sha256 });
      return key;
    } catch (e) {
      log.error("upload failed", { bucket: bucketName, key, error: errorCode(e) });
      throw e;
    }
  }

  async getSignedUrl(
    bucket: BucketName,
    filekey: string,
    expiresIn: number = S3StorageProvider.SEVEN_DAY,
  ): Promise<string> {
    const client = this.client(bucket);
    if (!client) {
      throw new Error();
    }
    try {
      return client.presignedGetUrl(getBucketName(bucket), filekey, expiresIn);
    } catch (e) {
      log.error("signed url failed", { bucket: getBucketName(bucket), key: filekey, error: errorCode(e) });
      throw e;
    }
  }
}
