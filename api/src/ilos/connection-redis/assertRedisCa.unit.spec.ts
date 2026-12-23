import { describe, it } from "node:test";
import { assertThrows } from "@/lib/test/assert.ts";
import { assertRedisCa } from "./assertRedisCa.ts";

describe("assertRedisCa", () => {
  it("refuses rediss:// without CA", () => {
    assertThrows(() => assertRedisCa("rediss://172.16.0.20:6379/1", undefined), Error, "APP_REDIS_CA");
    assertThrows(() => assertRedisCa("REDISS://172.16.0.20:6379/1", undefined), Error, "APP_REDIS_CA");
  });

  it("accepts rediss:// with CA", () => {
    assertRedisCa("rediss://172.16.0.20:6379/1", "pem");
  });

  it("accepts redis:// without CA", () => {
    assertRedisCa("redis://redis:6379/1", undefined);
  });
});
