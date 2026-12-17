import { assertEquals, assertRejects } from "dep:assert";
import sinon from "dep:sinon";
import { afterAll, afterEach, beforeAll, describe, it } from "dep:testing-bdd";
import { createHash, createHmac } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { ConfigInterfaceResolver } from "@/ilos/common/index.ts";
import { setEnv } from "@/lib/env/index.ts";
import { BucketName } from "./interfaces/BucketName.ts";
import { S3StorageProvider } from "./S3StorageProvider.ts";

type Recorded = { method: string; url: string; headers: IncomingMessage["headers"]; body: Buffer };
type Reply = { status: number; headers?: Record<string, string>; body?: string };

const SECRET = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const NOW = new Date("2026-12-16T10:00:00Z");
const config = { get: (_k: string, fallback: unknown) => fallback } as unknown as ConfigInterfaceResolver;

function setS3Env(endpoint: string): void {
  setEnv("AWS_ENDPOINT", endpoint);
  setEnv("AWS_REGION", "fr-par");
  setEnv("AWS_BUCKET_PREFIX", "local-pdc");
  setEnv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE");
  setEnv("AWS_SECRET_ACCESS_KEY", SECRET);
  setEnv("AWS_BUCKET_EXPORT_ACCESS_KEY_ID");
  setEnv("AWS_BUCKET_EXPORT_SECRET_ACCESS_KEY");
  setEnv("AWS_BUCKET_APPELS_DE_FONDS_ACCESS_KEY_ID");
  setEnv("AWS_BUCKET_APPELS_DE_FONDS_SECRET_ACCESS_KEY");
}

async function makeProvider(endpoint: string): Promise<S3StorageProvider> {
  setS3Env(endpoint);
  const provider = new S3StorageProvider(config);
  await provider.init();
  return provider;
}

const sha256 = (b: Uint8Array | string) => createHash("sha256").update(b).digest("hex");
async function tmpFile(): Promise<string> {
  return join(await mkdtemp(join(tmpdir(), "s3-spec-")), "file.csv");
}

const signedHeaders = (r: Recorded) => /SignedHeaders=([^,]+)/.exec(String(r.headers.authorization))?.[1];

// Server-side SigV4 check, written independently from the client under test.
const hmac = (k: string | Buffer, d: string) => createHmac("sha256", k).update(d).digest();
const rfc3986 = (s: string) =>
  encodeURIComponent(s).replace(/[!'()*]/g, (c) => "%" + c.charCodeAt(0).toString(16).toUpperCase());
function expectedAuthorization(r: Recorded): string {
  const [path, query = ""] = r.url.split("?");
  const canonicalQuery = query.split("&").filter(Boolean)
    .map((p) => p.split("=").map((v) => rfc3986(decodeURIComponent(v ?? ""))))
    .map(([k, v = ""]) => `${k}=${v}`).sort().join("&");
  const names = signedHeaders(r)!.split(";");
  const canonical = [
    r.method,
    path,
    canonicalQuery,
    names.map((n) => `${n}:${r.headers[n]}\n`).join(""),
    names.join(";"),
    r.headers["x-amz-content-sha256"],
  ].join("\n");
  const date = String(r.headers["x-amz-date"]);
  const scope = `${date.slice(0, 8)}/fr-par/s3/aws4_request`;
  const toSign = ["AWS4-HMAC-SHA256", date, scope, sha256(canonical)].join("\n");
  const key = ["fr-par", "s3", "aws4_request"].reduce((k, d) => hmac(k, d), hmac(`AWS4${SECRET}`, date.slice(0, 8)));
  const signature = createHmac("sha256", key).update(toSign).digest("hex");
  return `AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/${scope}, SignedHeaders=${
    names.join(";")
  }, Signature=${signature}`;
}

describe("S3StorageProvider", () => {
  let server: Server;
  let endpoint: string;
  let requests: Recorded[] = [];
  let replies: Reply[] = [];

  beforeAll(async () => {
    server = createServer((req: IncomingMessage, res: ServerResponse) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        requests.push({ method: req.method!, url: req.url!, headers: req.headers, body: Buffer.concat(chunks) });
        const reply = replies.shift() ?? { status: 500 };
        res.writeHead(reply.status, reply.headers ?? {});
        res.end(reply.body ?? "");
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    endpoint = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  afterEach(() => {
    sinon.restore();
    requests = [];
    replies = [];
  });

  describe("getSignedUrl", () => {
    it("presigns a GET with query-string SigV4", async () => {
      const provider = await makeProvider("https://s3.fr-par.scw.cloud");
      sinon.useFakeTimers({ now: NOW, toFake: ["Date"] });
      const url = await provider.getSignedUrl(BucketName.APDF, "1153/APDF-2026-11-1153-344-ecov.xlsx", 4200);
      assertEquals(
        url,
        "https://s3.fr-par.scw.cloud/local-pdc-appels-de-fonds/1153/APDF-2026-11-1153-344-ecov.xlsx" +
          "?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
          "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20261216%2Ffr-par%2Fs3%2Faws4_request" +
          "&X-Amz-Date=20261216T100000Z&X-Amz-Expires=4200&X-Amz-SignedHeaders=host" +
          "&X-Amz-Signature=325a4546dcc16d978f4edcdbec1832d68cd9333fdbec849061ce6cb87bd7be98",
      );
    });

    it("encodes spaces and unicode in the key", async () => {
      const provider = await makeProvider("http://127.0.0.1:9000");
      sinon.useFakeTimers({ now: NOW, toFake: ["Date"] });
      const url = await provider.getSignedUrl(BucketName.Export, "dossier/été 2026.csv", 60);
      assertEquals(
        url,
        "http://127.0.0.1:9000/local-pdc-export/dossier/%C3%A9t%C3%A9%202026.csv" +
          "?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
          "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20261216%2Ffr-par%2Fs3%2Faws4_request" +
          "&X-Amz-Date=20261216T100000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host" +
          "&X-Amz-Signature=0517e565e4c937c434686a14d87d4a20e59a03b78b1466a147318d91dc809fb4",
      );
    });

    it("rejects an expiry above 7 days", async () => {
      const provider = await makeProvider("https://s3.fr-par.scw.cloud");
      await assertRejects(() => provider.getSignedUrl(BucketName.Export, "a.csv", 604801));
    });
  });

  describe("list", () => {
    it("iterates ListObjectsV2 pages with the continuation token", async () => {
      const provider = await makeProvider(endpoint);
      sinon.useFakeTimers({ now: NOW, toFake: ["Date"] });
      replies = [
        {
          status: 200,
          body: `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>local-pdc-appels-de-fonds</Name>
<Prefix>1153</Prefix><KeyCount>1</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>true</IsTruncated>
<NextContinuationToken>tok/en+1=</NextContinuationToken>
<Contents><Key>1153/a&amp;b.xlsx</Key><LastModified>2026-12-01T08:00:00.000Z</LastModified>
<ETag>&quot;abc123&quot;</ETag><Size>42</Size><StorageClass>STANDARD</StorageClass></Contents>
</ListBucketResult>`,
        },
        {
          status: 200,
          body: `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>
<Contents><Key>1153/empty.xlsx</Key><LastModified>2026-12-02T09:30:00.000Z</LastModified>
<ETag>"def456"</ETag><Size>0</Size></Contents>
</ListBucketResult>`,
        },
      ];

      const list = await provider.list(BucketName.APDF, "1153");

      assertEquals(list.map((o) => ({ key: o.key, size: o.size, etag: o.etag, lastModified: o.lastModified })), [
        { key: "1153/a&b.xlsx", size: 42, etag: "abc123", lastModified: new Date("2026-12-01T08:00:00.000Z") },
        { key: "1153/empty.xlsx", size: 0, etag: "def456", lastModified: new Date("2026-12-02T09:30:00.000Z") },
      ]);
      assertEquals(requests.length, 2);
      const [first, second] = requests.map((r) => new URL(r.url, endpoint));
      assertEquals(requests.map((r) => r.method), ["GET", "GET"]);
      assertEquals(first.pathname, "/local-pdc-appels-de-fonds/");
      assertEquals(Object.fromEntries(first.searchParams), {
        "list-type": "2",
        prefix: "1153",
        delimiter: "",
        "max-keys": "1000",
      });
      assertEquals(second.searchParams.get("continuation-token"), "tok/en+1=");
      assertEquals(second.searchParams.get("prefix"), "1153");
      assertEquals(signedHeaders(requests[0]), "host;x-amz-content-sha256;x-amz-date");
      assertEquals(requests[0].headers["x-amz-content-sha256"], sha256(""));
      assertEquals(requests[0].headers["x-amz-date"], "20261216T100000Z");
      assertEquals(requests[0].headers.authorization, expectedAuthorization(requests[0]));
    });

    it("maps an S3 error to its code", async () => {
      const provider = await makeProvider(endpoint);
      replies = [{
        status: 403,
        body: `<?xml version="1.0"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`,
      }];
      const err = await assertRejects(() => provider.list(BucketName.Export));
      assertEquals((err as { code?: string }).code, "AccessDenied");
      assertEquals((err as { statusCode?: number }).statusCode, 403);
    });
  });

  describe("upload", () => {
    it("PUTs the file in a single signed request", async () => {
      const provider = await makeProvider(endpoint);
      const filepath = await tmpFile();
      const content = "id;date\n1;2026-12-16\n2;2026-12-17\n";
      await writeFile(filepath, content);
      sinon.useFakeTimers({ now: NOW, toFake: ["Date"] });
      replies = [{ status: 200, headers: { ETag: '"etag"' } }];

      try {
        const key = await provider.upload(BucketName.Export, filepath, "export été.csv", "2026");
        assertEquals(key, "2026/export été.csv");
      } finally {
        await rm(filepath, { force: true });
      }

      assertEquals(requests.length, 1);
      const [req] = requests;
      assertEquals(req.method, "PUT");
      assertEquals(req.url, "/local-pdc-export/2026/export%20%C3%A9t%C3%A9.csv");
      assertEquals(req.body.toString(), content);
      assertEquals(req.headers["content-length"], String(content.length));
      assertEquals(req.headers["x-amz-content-sha256"], sha256(content));
      assertEquals(req.headers["x-amz-date"], "20261216T100000Z");
      assertEquals(signedHeaders(req), "host;x-amz-content-sha256;x-amz-date");
      assertEquals(req.headers.authorization, expectedAuthorization(req));
    });

    it("rejects when the file does not exist", async () => {
      const provider = await makeProvider(endpoint);
      await assertRejects(() => provider.upload(BucketName.Export, "/nonexistent/file.csv"));
      assertEquals(requests.length, 0);
    });

    it("rejects on a non-2xx response", async () => {
      const provider = await makeProvider(endpoint);
      const filepath = await tmpFile();
      await writeFile(filepath, "x");
      replies = [{
        status: 400,
        body: `<?xml version="1.0"?><Error><Code>EntityTooLarge</Code><Message>too large</Message></Error>`,
      }];
      try {
        const err = await assertRejects(() => provider.upload(BucketName.Export, filepath));
        assertEquals((err as { code?: string }).code, "EntityTooLarge");
      } finally {
        await rm(filepath, { force: true });
      }
    });
  });
});
