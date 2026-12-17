import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, it } from "node:test";

// Run as a subprocess with --no-lock: typescript must not enter deno.lock.
const codemod = join(import.meta.dirname!, "node-test.ts");

const lines = (...l: string[]) => l.join("\n") + "\n";

const fixtures: Record<string, string> = {
  "rename.spec.ts": lines(
    `import { afterAll, beforeAll, describe, it } from "dep:testing-bdd";`,
    `beforeAll(() => {});`,
    `afterAll(() => {});`,
  ),
  "collision.spec.ts": lines(
    `import { afterAll, beforeAll, describe, it } from "dep:testing-bdd";`,
    `describe("x", () => {`,
    `  const { before, after } = makeDbBeforeAfter();`,
    `  beforeAll(async () => {`,
    `    db = await before();`,
    `  });`,
    `  afterAll(async () => {`,
    `    await after(db);`,
    `  });`,
    `});`,
  ),
  "half-collision.spec.ts": lines(
    `import { afterAll, beforeAll } from "dep:testing-bdd";`,
    `const { after } = make();`,
    `beforeAll(() => {});`,
    `afterAll(() => after());`,
  ),
  "comparisons.spec.ts": lines(
    `import { assertGreater, assertGreaterOrEqual, assertLess, assertLessOrEqual } from "dep:assert";`,
    `assertLess(a, b);`,
    `assertLessOrEqual(a + 1, b, "msg");`,
    `assertGreater(x.y, 0);`,
    `assertGreaterOrEqual(f(), g());`,
  ),
  "partial.spec.ts": lines(
    `import assert from "node:assert/strict";`,
    `import { describe, it } from "node:test";`,
    `import { assertEquals, assertRejects } from "dep:assert";`,
    `import { assertObjectMatch } from "@/lib/test/assert.ts";`,
    `describe("x", () => it("y", () => assertEquals(1, 1)));`,
  ),
  "partial-bdd.spec.ts": lines(
    `import { describe } from "node:test";`,
    `import { it } from "dep:testing-bdd";`,
    `describe("x", () => it("y", () => {}));`,
  ),
  "done.spec.ts": lines(
    `import assert from "node:assert/strict";`,
    `import { it } from "node:test";`,
    `it("y", () => assert.ok(true));`,
  ),
};

let dir: string;
let stdout: string;

const result = (name: string) => readFileSync(join(dir, name), "utf8");
const count = (text: string, re: RegExp) => text.match(re)?.length ?? 0;

describe("node-test codemod", () => {
  before(() => {
    dir = mkdtempSync(join(tmpdir(), "codemod-node-test-"));
    for (const [name, source] of Object.entries(fixtures)) writeFileSync(join(dir, name), source);
    stdout = execFileSync("deno", ["run", "-A", "--no-lock", codemod, dir], { encoding: "utf8" });
  });

  after(() => rmSync(dir, { recursive: true, force: true }));

  it("renames beforeAll/afterAll to before/after", () => {
    const text = result("rename.spec.ts");
    assert.ok(text.includes(`import { after, before, describe, it } from "node:test";`));
    assert.ok(text.includes(`before(() => {});`) && text.includes(`after(() => {});`));
  });

  it("aliases the hooks when before/after are destructured locally", () => {
    const text = result("collision.spec.ts");
    assert.ok(text.includes(`import { after as afterAll, before as beforeAll, describe, it } from "node:test";`));
    assert.ok(text.includes(`beforeAll(async () => {`) && text.includes(`afterAll(async () => {`));
    assert.ok(text.includes(`db = await before();`) && text.includes(`await after(db);`));
  });

  it("aliases only the hook that clashes", () => {
    const text = result("half-collision.spec.ts");
    assert.ok(text.includes(`import { after as afterAll, before } from "node:test";`));
    assert.ok(text.includes(`before(() => {});`) && text.includes(`afterAll(() => after());`));
  });

  it("rewrites assertLess and friends to assert.ok", () => {
    const text = result("comparisons.spec.ts");
    assert.ok(text.startsWith(`import assert from "node:assert/strict";\n`));
    assert.ok(text.includes(`assert.ok(a < b);`));
    assert.ok(text.includes(`assert.ok((a + 1) <= b, "msg");`));
    assert.ok(text.includes(`assert.ok(x.y > 0);`));
    assert.ok(text.includes(`assert.ok(f() >= g());`));
    assert.ok(!stdout.includes("comparisons.spec.ts"), "no manual follow-up expected");
  });

  it("completes a partially converted file without duplicating imports", () => {
    const text = result("partial.spec.ts");
    assert.equal(count(text, /from "node:assert\/strict"/g), 1);
    assert.equal(count(text, /from "node:test"/g), 1);
    assert.equal(count(text, /\/lib\/test\/assert\.ts/g), 1);
    assert.ok(text.includes(`import { assertObjectMatch, assertRejects } from "@/lib/test/assert.ts";`));
    assert.ok(text.includes(`assert.deepStrictEqual(1, 1)`));
    assert.ok(!text.includes("dep:assert"));
  });

  it("merges std bdd imports into an existing node:test import", () => {
    const text = result("partial-bdd.spec.ts");
    assert.ok(text.includes(`import { describe, it } from "node:test";`));
    assert.equal(count(text, /from "node:test"/g), 1);
  });

  it("leaves a fully converted file untouched", () => {
    assert.equal(result("done.spec.ts"), fixtures["done.spec.ts"]);
  });
});
