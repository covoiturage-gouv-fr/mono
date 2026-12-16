import { createHash, createHmac } from "node:crypto";

export const ALGORITHM = "AWS4-HMAC-SHA256";
export const EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
export const MAX_PRESIGN_EXPIRY = 604800;

export type Credentials = { accessKey: string; secretKey: string };
export type SigningContext = Credentials & { region: string; service?: string; date: Date };
export type QueryParams = [string, string][];

export function sha256Hex(data: string | Uint8Array): string {
  return createHash("sha256").update(data).digest("hex");
}

// RFC 3986: encodeURIComponent leaves !'()* unencoded, SigV4 does not.
export function uriEncode(value: string, encodeSlash = true): string {
  const encoded = encodeURIComponent(value).replace(
    /[!'()*]/g,
    (c) => "%" + c.charCodeAt(0).toString(16).toUpperCase(),
  );
  return encodeSlash ? encoded : encoded.replaceAll("%2F", "/");
}

export function objectPath(bucket: string, key: string): string {
  return `/${uriEncode(bucket)}/${uriEncode(key, false)}`;
}

export function amzDate(date: Date): string {
  return date.toISOString().replace(/[-:]/g, "").slice(0, 15) + "Z";
}

export function scope(date: Date, region: string, service = "s3"): string {
  return `${amzDate(date).slice(0, 8)}/${region}/${service}/aws4_request`;
}

export function canonicalQuery(query: QueryParams): string {
  return query
    .map(([k, v]) => [uriEncode(k), uriEncode(v)])
    .sort(([ak, av], [bk, bv]) => (ak < bk ? -1 : ak > bk ? 1 : av < bv ? -1 : av > bv ? 1 : 0))
    .map(([k, v]) => `${k}=${v}`)
    .join("&");
}

/** headers: lowercase names, all of them signed */
export function canonicalRequest(
  method: string,
  path: string,
  query: QueryParams,
  headers: Record<string, string>,
  payloadHash: string,
): string {
  const names = Object.keys(headers).sort();
  return [
    method,
    path,
    canonicalQuery(query),
    names.map((n) => `${n}:${headers[n].trim().replace(/ +/g, " ")}\n`).join(""),
    names.join(";"),
    payloadHash,
  ].join("\n");
}

export function stringToSign(date: Date, credentialScope: string, canonical: string): string {
  return [ALGORITHM, amzDate(date), credentialScope, sha256Hex(canonical)].join("\n");
}

export function signingKey(secretKey: string, date: Date, region: string, service = "s3"): Buffer {
  const kDate = createHmac("sha256", `AWS4${secretKey}`).update(amzDate(date).slice(0, 8)).digest();
  const kRegion = createHmac("sha256", kDate).update(region).digest();
  const kService = createHmac("sha256", kRegion).update(service).digest();
  return createHmac("sha256", kService).update("aws4_request").digest();
}

export function signature(ctx: SigningContext, canonical: string): string {
  const key = signingKey(ctx.secretKey, ctx.date, ctx.region, ctx.service);
  const toSign = stringToSign(ctx.date, scope(ctx.date, ctx.region, ctx.service), canonical);
  return createHmac("sha256", key).update(toSign).digest("hex");
}

/** Returns the headers to send, including x-amz-date, x-amz-content-sha256 and authorization. */
export function signRequest(
  ctx: SigningContext,
  req: { method: string; host: string; path: string; query: QueryParams; payloadHash: string },
): Record<string, string> {
  const headers: Record<string, string> = {
    host: req.host,
    "x-amz-content-sha256": req.payloadHash,
    "x-amz-date": amzDate(ctx.date),
  };
  const canonical = canonicalRequest(req.method, req.path, req.query, headers, req.payloadHash);
  const signedHeaders = Object.keys(headers).sort().join(";");
  const credential = `${ctx.accessKey}/${scope(ctx.date, ctx.region, ctx.service)}`;
  headers.authorization = `${ALGORITHM} Credential=${credential}, SignedHeaders=${signedHeaders}, ` +
    `Signature=${signature(ctx, canonical)}`;
  return headers;
}

/** Query-string SigV4 (host is the only signed header, payload unsigned). */
export function presignUrl(
  ctx: SigningContext,
  req: { method: string; origin: string; host: string; path: string; expiresIn: number },
): string {
  if (!Number.isInteger(req.expiresIn) || req.expiresIn < 1 || req.expiresIn > MAX_PRESIGN_EXPIRY) {
    throw new RangeError(`Presigned URL expiry must be between 1 and ${MAX_PRESIGN_EXPIRY} seconds`);
  }
  const query: QueryParams = [
    ["X-Amz-Algorithm", ALGORITHM],
    ["X-Amz-Credential", `${ctx.accessKey}/${scope(ctx.date, ctx.region, ctx.service)}`],
    ["X-Amz-Date", amzDate(ctx.date)],
    ["X-Amz-Expires", String(req.expiresIn)],
    ["X-Amz-SignedHeaders", "host"],
  ];
  const canonical = canonicalRequest(req.method, req.path, query, { host: req.host }, "UNSIGNED-PAYLOAD");
  query.push(["X-Amz-Signature", signature(ctx, canonical)]);
  return `${req.origin}${req.path}?${query.map(([k, v]) => `${k}=${uriEncode(v)}`).join("&")}`;
}
