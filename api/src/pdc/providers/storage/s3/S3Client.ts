import { request as httpRequest, type RequestOptions } from "node:http";
import { request as httpsRequest } from "node:https";
import type { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { EMPTY_SHA256, objectPath, presignUrl, type QueryParams, signRequest, uriEncode } from "./sigv4.ts";
import { type ListObjectsPage, parseErrorCode, parseListObjectsV2, type S3Object } from "./xml.ts";

export type S3ClientOptions = {
  endpoint: string;
  region: string;
  accessKey: string;
  secretKey: string;
  timeoutMs?: number;
};

export type PutObjectBody = {
  stream: Readable;
  size: number;
  sha256: string;
};

/** Single PUT limit of S3. */
export const MAX_PUT_SIZE = 5 * 1024 ** 3;
/** 1000 pages of 1000 keys. */
export const MAX_LIST_PAGES = 1000;
const DEFAULT_TIMEOUT_MS = 30_000;
const UPLOAD_TIMEOUT_MS = 30 * 60_000;
const MAX_RESPONSE_BYTES = 2 * 1024 ** 2;

export class S3Error extends Error {
  override name = "S3Error";
  readonly statusCode: number;
  readonly code: string;
  constructor(statusCode: number, code: string, operation: string) {
    super(`S3 ${operation} failed: ${statusCode} ${code}`);
    this.statusCode = statusCode;
    this.code = code;
  }
}

// "." and ".." segments are normalised away by HTTP clients and servers, which breaks the signature.
function checkKey(key: string): string {
  if (!key || !key.isWellFormed() || key.split("/").some((s) => s === "." || s === "..")) {
    throw new RangeError("Invalid S3 object key");
  }
  return key;
}

/**
 * Path-style S3 client limited to ListObjectsV2, single PUT and presigned GET.
 * node:http(s) rather than fetch: Deno's fetch drops Content-Length on streamed bodies (S3 answers 411).
 */
export class S3Client {
  readonly #url: URL;
  readonly #origin: string;
  readonly #host: string;
  readonly #region: string;
  readonly #accessKey: string;
  readonly #secretKey: string;
  readonly #timeoutMs: number;

  constructor(options: S3ClientOptions) {
    const url = new URL(options.endpoint);
    if (url.protocol !== "https:" && url.protocol !== "http:") {
      throw new Error("S3 endpoint must be an http(s) URL");
    }
    // userinfo and path of the endpoint are ignored, like the previous client did
    this.#url = url;
    this.#origin = url.origin;
    this.#host = url.host;
    this.#region = options.region;
    this.#accessKey = options.accessKey;
    this.#secretKey = options.secretKey;
    this.#timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  }

  async *listObjects(bucket: string, prefix = ""): AsyncGenerator<S3Object> {
    let token: string | undefined;
    let pages = 0;
    do {
      if (++pages > MAX_LIST_PAGES) throw new Error(`ListObjectsV2 returned more than ${MAX_LIST_PAGES} pages`);
      const query: QueryParams = [["list-type", "2"], ["prefix", prefix], ["delimiter", ""], ["max-keys", "1000"]];
      if (token) query.push(["continuation-token", token]);
      const text = await this.#request("ListObjectsV2", "GET", `/${uriEncode(bucket)}/`, query);
      const page: ListObjectsPage = parseListObjectsV2(text);
      yield* page.objects;
      if (page.nextContinuationToken && page.nextContinuationToken === token) {
        throw new Error("ListObjectsV2 returned a repeated continuation token");
      }
      token = page.nextContinuationToken;
    } while (token);
  }

  async putObject(bucket: string, key: string, body: PutObjectBody): Promise<void> {
    try {
      const path = objectPath(bucket, checkKey(key));
      if (body.size > MAX_PUT_SIZE) throw new RangeError(`Object larger than ${MAX_PUT_SIZE} bytes`);
      await this.#request("PutObject", "PUT", path, [], body, UPLOAD_TIMEOUT_MS);
    } catch (e) {
      body.stream.destroy();
      throw e;
    }
  }

  presignedGetUrl(bucket: string, key: string, expiresIn: number): string {
    return presignUrl(this.#signingContext(), {
      method: "GET",
      origin: this.#origin,
      host: this.#host,
      path: objectPath(bucket, checkKey(key)),
      expiresIn,
    });
  }

  #signingContext() {
    return { accessKey: this.#accessKey, secretKey: this.#secretKey, region: this.#region, date: new Date() };
  }

  async #request(
    operation: string,
    method: string,
    path: string,
    query: QueryParams,
    body?: PutObjectBody,
    timeoutMs = this.#timeoutMs,
  ): Promise<string> {
    const payloadHash = body?.sha256 ?? EMPTY_SHA256;
    const headers: Record<string, string> = signRequest(this.#signingContext(), {
      method,
      host: this.#host,
      path,
      query,
      payloadHash,
    });
    headers["content-length"] = String(body?.size ?? 0);
    const search = query.map(([k, v]) => `${uriEncode(k)}=${uriEncode(v)}`).join("&");
    const { status, text } = await this.#send({
      protocol: this.#url.protocol,
      hostname: this.#url.hostname,
      port: this.#url.port || undefined,
      method,
      path: `${path}${search ? `?${search}` : ""}`,
      headers,
      signal: AbortSignal.timeout(timeoutMs),
    }, body?.stream);
    if (status < 200 || status >= 300) {
      throw new S3Error(status, parseErrorCode(text) ?? "UnknownError", operation);
    }
    return text;
  }

  #send(options: RequestOptions, body?: Readable): Promise<{ status: number; text: string }> {
    return new Promise((resolve, reject) => {
      const send = options.protocol === "https:" ? httpsRequest : httpRequest;
      const req = send(options, (res) => {
        const chunks: Buffer[] = [];
        let length = 0;
        res.on("data", (chunk: Buffer) => {
          length += chunk.length;
          if (length > MAX_RESPONSE_BYTES) return res.destroy(new Error("S3 response too large"));
          chunks.push(chunk);
        });
        res.on("end", () => resolve({ status: res.statusCode ?? 0, text: Buffer.concat(chunks).toString("utf8") }));
        res.on("error", reject);
      });
      req.on("error", reject);
      if (body) pipeline(body, req).catch(reject);
      else req.end();
    });
  }
}
