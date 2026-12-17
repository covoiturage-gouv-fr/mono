import type { ContextType } from "@/ilos/common/index.ts";
import { assertEquals } from "dep:assert";
import { it } from "dep:testing-bdd";
import { VersionedValidatorMiddleware } from "./VersionedValidatorMiddleware.ts";

const schemas = { default: "a", v3_5: "b" };
const run = async (range?: string) => {
  const used: string[] = [];
  const middleware = new VersionedValidatorMiddleware({ validate: (_p: unknown, s: string) => used.push(s) } as never);
  await middleware.process(
    {},
    { call: { api_version_range: range } } as ContextType,
    (() => undefined) as never,
    schemas,
  );
  return used;
};

it("v3.5 utilise le schéma v3.5", async () => {
  assert.deepStrictEqual(await run(">=3.5.0 <3.6.0"), ["b"]);
});

it("les autres plages gardent le schéma historique", async () => {
  assert.deepStrictEqual(await run(">=3.4.0 <3.5.0"), ["a"]);
  assert.deepStrictEqual(await run(">=3.0.0 <4.0.0"), ["a"]);
  assert.deepStrictEqual(await run(undefined), ["a"]);
});
