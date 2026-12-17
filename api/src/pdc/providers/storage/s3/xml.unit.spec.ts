import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "@/lib/test/assert.ts";
import { decodeXml, parseErrorCode, parseListObjectsV2 } from "./xml.ts";

describe("s3 xml", () => {
  it("decodes predefined and numeric entities only", () => {
    assert.deepStrictEqual(
      decodeXml("a&amp;b &lt;&gt; &quot;&apos; &#233;&#xE9; &foo; &#x110000;"),
      "a&b <> \"' éé &foo; &#x110000;",
    );
    assert.deepStrictEqual(decodeXml("&amp;lt;"), "&lt;");
  });

  it("parses a truncated ListObjectsV2 page", () => {
    const page = parseListObjectsV2(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>b</Name><Prefix>1153</Prefix><IsTruncated>true</IsTruncated>
  <Contents><Key>1153/a&amp;b été.xlsx</Key><LastModified>2026-12-01T08:00:00.000Z</LastModified>
    <ETag>&quot;abc&quot;</ETag><Size>42</Size>
    <Owner><ID>x</ID></Owner></Contents>
  <Contents><Key>1153/c.xlsx</Key><LastModified>2026-12-02T08:00:00Z</LastModified><ETag>"def"</ETag><Size>0</Size></Contents>
  <NextContinuationToken>a/b+c=</NextContinuationToken>
</ListBucketResult>`);
    assert.deepStrictEqual(page, {
      objects: [
        {
          type: "Object",
          key: "1153/a&b été.xlsx",
          lastModified: new Date("2026-12-01T08:00:00.000Z"),
          etag: "abc",
          size: 42,
        },
        { type: "Object", key: "1153/c.xlsx", lastModified: new Date("2026-12-02T08:00:00Z"), etag: "def", size: 0 },
      ],
      nextContinuationToken: "a/b+c=",
    });
  });

  it("returns no token on the last page and handles an empty listing", () => {
    assert.deepStrictEqual(
      parseListObjectsV2("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"),
      {
        objects: [],
      },
    );
  });

  it("rejects unexpected documents", () => {
    assertThrows(() => parseListObjectsV2("<Error><Code>NoSuchBucket</Code></Error>"));
    assertThrows(() => parseListObjectsV2("<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>"));
  });

  it("rejects an unclosed <Contents> in linear time", () => {
    const xml = "<ListBucketResult>" + "<Contents><Key>k</Key>".repeat(2 * 1024 ** 2 / 22) + "</ListBucketResult>";
    const start = performance.now();
    assertThrows(() => parseListObjectsV2(xml), Error, "Unclosed <Contents>");
    assert.ok((performance.now() - start) < 200);
  });

  it("extracts the S3 error code", () => {
    assert.deepStrictEqual(
      parseErrorCode('<?xml version="1.0"?><Error><Code>AccessDenied</Code><Message>x</Message></Error>'),
      "AccessDenied",
    );
    assert.deepStrictEqual(parseErrorCode("<html>bad gateway</html>"), undefined);
  });
});
