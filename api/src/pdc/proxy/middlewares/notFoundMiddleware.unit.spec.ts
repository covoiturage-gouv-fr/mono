import { assertEquals } from "dep:assert";
import { it } from "dep:testing-bdd";
import { notFoundMiddleware } from "./notFoundMiddleware.ts";

it("répond un 404 JSON plutôt qu'une page HTML", () => {
  let status = 0;
  let body: unknown;
  const res = {
    status(code: number) {
      status = code;
      return { json: (b: unknown) => (body = b) };
    },
  };
  // deno-lint-ignore no-explicit-any
  notFoundMiddleware({} as any, res as any, (() => {}) as any);
  assertEquals(status, 404);
  assertEquals((body as { error: { message: string } }).error.message, "Not Found");
});
