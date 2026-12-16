import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { assertRejects, assertStringIncludes, assertThrows } from "#/lib/test/assert.ts";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { Readable } from "node:stream";
import { MAX_LIST_PAGES, MAX_PUT_SIZE, S3Client, S3Error } from "./S3Client.ts";

const SECRET = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

describe("S3Client", () => {
  let server: Server;
  let endpoint: string;
  let handler: (req: IncomingMessage, res: ServerResponse) => void = () => {};
  let hits = 0;

  before(async () => {
    server = createServer((req, res) => {
      hits++;
      handler(req, res);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    endpoint = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  const client = (timeoutMs?: number) =>
    new S3Client({ endpoint, region: "fr-par", accessKey: "AKIAIOSFODNN7EXAMPLE", secretKey: SECRET, timeoutMs });

  it("rejects non-http endpoints", () => {
    assertThrows(() => new S3Client({ endpoint: "ftp://x", region: "r", accessKey: "a", secretKey: "s" }));
  });

  it("aborts after the timeout", async () => {
    handler = () => {};
    await assertRejects(async () => {
      for await (const _ of client(50).listObjects("bucket")) { /* drain */ }
    });
  });

  it("does not follow redirects and keeps secrets out of errors", async () => {
    handler = (_req, res) => {
      res.writeHead(301, { location: "http://elsewhere.test/" });
      res.end("<html>moved</html>");
    };
    const err = await assertRejects(async () => {
      for await (const _ of client().listObjects("bucket")) { /* drain */ }
    }, S3Error);
    assert.deepStrictEqual((err as S3Error).statusCode, 301);
    assert.deepStrictEqual((err as S3Error).code, "UnknownError");
    assert.deepStrictEqual(err.message.includes(SECRET) || err.message.includes("AKIA"), false);
    assertStringIncludes(err.message, "ListObjectsV2");
  });

  const truncated = (token: string) =>
    `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>${token}</NextContinuationToken>` +
    `<Contents><Key>k</Key><Size>1</Size></Contents></ListBucketResult>`;

  it("stops when the continuation token repeats", async () => {
    hits = 0;
    handler = (_req, res) => res.end(truncated("same"));
    await assertRejects(
      async () => {
        for await (const _ of client().listObjects("bucket")) { /* drain */ }
      },
      Error,
      "repeated continuation token",
    );
    assert.deepStrictEqual(hits, 2);
  });

  it("caps the number of pages", async () => {
    hits = 0;
    handler = (_req, res) => res.end(truncated(`t${hits}`));
    await assertRejects(
      async () => {
        for await (const _ of client().listObjects("bucket")) { /* drain */ }
      },
      Error,
      `more than ${MAX_LIST_PAGES} pages`,
    );
    assert.deepStrictEqual(hits, MAX_LIST_PAGES);
  });

  for (const key of ["a/../b", "./a", "a/.", "..", "", "a\uD800b"]) {
    it(`refuses the key ${JSON.stringify(key)} and releases the stream`, async () => {
      hits = 0;
      const stream = Readable.from([Buffer.from("x")]);
      await assertRejects(() => client().putObject("bucket", key, { stream, size: 1, sha256: "x" }), RangeError);
      assert.deepStrictEqual(hits, 0);
      assert.deepStrictEqual(stream.destroyed, true);
      assertThrows(() => client().presignedGetUrl("bucket", key, 60), RangeError);
    });
  }

  it("accepts dots inside key segments", () => {
    assertStringIncludes(client().presignedGetUrl("bucket", "a/.b/c..d/e.", 60), "/bucket/a/.b/c..d/e.?");
  });

  it("refuses objects above the single PUT limit without sending them", async () => {
    hits = 0;
    const stream = Readable.from([]);
    await assertRejects(
      () => client().putObject("bucket", "k", { stream, size: MAX_PUT_SIZE + 1, sha256: "x" }),
      RangeError,
    );
    assert.deepStrictEqual(hits, 0);
    assert.deepStrictEqual(stream.destroyed, true);
  });
});
