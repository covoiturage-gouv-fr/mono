import { assertEquals, assertThrows } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import {
  amzDate,
  canonicalQuery,
  canonicalRequest,
  EMPTY_SHA256,
  objectPath,
  presignUrl,
  sha256Hex,
  signature,
  signingKey,
  signRequest,
  uriEncode,
} from "./sigv4.ts";

// Test vectors from the AWS documentation (sig-v4-header-based-auth, sigv4-query-string-auth, IAM signing key).
const AWS = {
  accessKey: "AKIAIOSFODNN7EXAMPLE",
  secretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
  region: "us-east-1",
  date: new Date("2013-05-24T00:00:00Z"),
};
const HOST = "examplebucket.s3.amazonaws.com";

describe("sigv4", () => {
  it("derives the documented signing key", () => {
    const key = signingKey(
      "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
      new Date("2012-02-15T00:00:00Z"),
      "us-east-1",
      "iam",
    );
    assertEquals(key.toString("hex"), "f4780e2d9f65fa895f9c67b32ce1baf0b0d8a43505a000a1a9e090d414db404d");
  });

  it("formats x-amz-date", () => {
    assertEquals(amzDate(new Date("2013-05-24T01:02:03.456Z")), "20130524T010203Z");
  });

  it("presigns the documented GET example", () => {
    const url = presignUrl(AWS, {
      method: "GET",
      origin: `https://${HOST}`,
      host: HOST,
      path: "/test.txt",
      expiresIn: 86400,
    });
    assertEquals(
      url,
      "https://examplebucket.s3.amazonaws.com/test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
        "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request" +
        "&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host" +
        "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404",
    );
  });

  it("rejects presign expiries outside 1 s - 7 days", () => {
    const req = { method: "GET", origin: `https://${HOST}`, host: HOST, path: "/a" };
    assertThrows(() => presignUrl(AWS, { ...req, expiresIn: 0 }), RangeError);
    assertThrows(() => presignUrl(AWS, { ...req, expiresIn: 604801 }), RangeError);
    assertThrows(() => presignUrl(AWS, { ...req, expiresIn: 1.5 }), RangeError);
  });

  it("signs the documented GET Object (Range) example", () => {
    const canonical = canonicalRequest("GET", "/test.txt", [], {
      host: HOST,
      range: "bytes=0-9",
      "x-amz-content-sha256": EMPTY_SHA256,
      "x-amz-date": "20130524T000000Z",
    }, EMPTY_SHA256);
    assertEquals(signature(AWS, canonical), "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41");
  });

  it("signs the documented PUT Object example", () => {
    const payloadHash = sha256Hex("Welcome to Amazon S3.");
    assertEquals(payloadHash, "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072");
    const canonical = canonicalRequest("PUT", "/" + uriEncode("test$file.text", false), [], {
      date: "Fri, 24 May 2013 00:00:00 GMT",
      host: HOST,
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": "20130524T000000Z",
      "x-amz-storage-class": "REDUCED_REDUNDANCY",
    }, payloadHash);
    assertEquals(signature(AWS, canonical), "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd");
  });

  it("signs the documented ListObjects example headers", () => {
    const headers = signRequest(AWS, {
      method: "GET",
      host: HOST,
      path: "/",
      query: [["prefix", "J"], ["max-keys", "2"]],
      payloadHash: EMPTY_SHA256,
    });
    assertEquals(headers, {
      host: HOST,
      "x-amz-content-sha256": EMPTY_SHA256,
      "x-amz-date": "20130524T000000Z",
      authorization: "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
        "SignedHeaders=host;x-amz-content-sha256;x-amz-date, " +
        "Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7",
    });
  });

  it("encodes per RFC 3986", () => {
    assertEquals(uriEncode("a b+c/d~e_f.g-h"), "a%20b%2Bc%2Fd~e_f.g-h");
    assertEquals(uriEncode("!'()*"), "%21%27%28%29%2A");
    assertEquals(uriEncode("été/x", false), "%C3%A9t%C3%A9/x");
    assertEquals(objectPath("my-bucket", "dir/sub dir/(1).csv"), "/my-bucket/dir/sub%20dir/%281%29.csv");
  });

  it("sorts the canonical query by encoded name then value", () => {
    assertEquals(
      canonicalQuery([["prefix", "a b"], ["list-type", "2"], ["a-b", "1"], ["a", "2"], ["a", "1"], ["x", ""]]),
      "a=1&a=2&a-b=1&list-type=2&prefix=a%20b&x=",
    );
  });
});
