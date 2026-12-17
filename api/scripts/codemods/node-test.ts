/**
 * Passe les tests de @std/{testing,assert,expect} (alias dep:*) à node:test et node:assert/strict.
 * Rejouable : un fichier déjà converti n'est pas touché, un fichier partiellement converti est complété
 * (les imports node:test, node:assert et @/lib/test/* existants sont fusionnés, pas dupliqués).
 *
 *   deno run -A --no-lock api/scripts/codemods/node-test.ts [--dry] [chemin...]   (défaut : api/src et api/e2e)
 *
 * --no-lock : typescript ne sert qu'au codemod, il ne doit pas entrer dans deno.lock.
 * Reste à la main : `expect.any(...)`, `describe({ name, ignore })` (-> `describe(name, { skip })`).
 */
import { readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
// deno-lint-ignore no-import-prefix -- typescript hors deno.lock (voir --no-lock)
import ts from "npm:typescript@6.0.3";

const SPECIFIERS = ["dep:testing-bdd", "dep:assert", "dep:expect", "dep:testing-mock"];
const BDD_RENAMES: Record<string, string> = { beforeAll: "before", afterAll: "after" };
const BDD_NAMES = new Set(["describe", "it", "beforeEach", "afterEach", ...Object.keys(BDD_RENAMES)]);

// std name -> node:assert/strict method, applied on the callee only
const ASSERT_METHODS: Record<string, string> = {
  assertEquals: "deepStrictEqual",
  assertNotEquals: "notDeepStrictEqual",
  assertStrictEquals: "strictEqual",
  assertMatch: "match",
};
// std comparison -> operator, rewritten as assert.ok(a < b[, msg])
const ASSERT_COMPARISONS: Record<string, string> = {
  assertLess: "<",
  assertLessOrEqual: "<=",
  assertGreater: ">",
  assertGreaterOrEqual: ">=",
};
// kept as is: semantics differ from node:assert (see src/lib/test/assert.ts)
const ASSERT_HELPERS = new Set([
  "assertRejects",
  "assertThrows",
  "assertObjectMatch",
  "assertStringIncludes",
  "assertInstanceOf",
]);
// Imports directs d'URL deno.land/std (assert) : traités comme dep:assert.
const canonical = (spec: string) => /^https:\/\/deno\.land\/std@[^/]+\/assert\//.test(spec) ? "dep:assert" : spec;
const MOCK_NAMES = new Set(["stub", "Stub"]);

type Edit = { start: number; end: number; text: string };

export interface Result {
  text: string;
  changed: boolean;
  manual: string[];
}

export function convert(fileName: string, source: string): Result {
  const sf = ts.createSourceFile(fileName, source, ts.ScriptTarget.Latest, true);
  const edits: Edit[] = [];
  const manual: string[] = [];
  const at = (n: ts.Node) => `${fileName}:${sf.getLineAndCharacterOfPosition(n.getStart()).line + 1}`;

  const imports = sf.statements.filter(
    (s): s is ts.ImportDeclaration =>
      ts.isImportDeclaration(s) && ts.isStringLiteral(s.moduleSpecifier) &&
      SPECIFIERS.includes(canonical(s.moduleSpecifier.text)),
  );
  if (!imports.length) return { text: source, changed: false, manual };

  const names = new Map<string, Set<string>>(); // specifier -> imported names
  for (const imp of imports) {
    const spec = canonical((imp.moduleSpecifier as ts.StringLiteral).text);
    const bindings = imp.importClause?.namedBindings;
    if (!bindings || !ts.isNamedImports(bindings)) {
      manual.push(`${at(imp)} unsupported import form`);
      continue;
    }
    const set = names.get(spec) ?? new Set<string>();
    for (const el of bindings.elements) {
      if (el.propertyName) manual.push(`${at(el)} aliased import ${el.getText()}`);
      set.add((el.propertyName ?? el.name).text);
    }
    names.set(spec, set);
  }

  const bdd = names.get("dep:testing-bdd") ?? new Set();
  const asserts = names.get("dep:assert") ?? new Set();
  const expects = names.get("dep:expect") ?? new Set();
  const mocks = names.get("dep:testing-mock") ?? new Set();

  const declared = new Set<string>();
  const collectDeclared = (n: ts.Node) => {
    // BindingElement: `const { before, after } = makeDbBeforeAfter()` must not clash with node:test hooks
    if (
      ts.isVariableDeclaration(n) || ts.isFunctionDeclaration(n) || ts.isParameter(n) || ts.isClassDeclaration(n) ||
      ts.isBindingElement(n)
    ) {
      if (n.name && ts.isIdentifier(n.name)) declared.add(n.name.text);
    }
    ts.forEachChild(n, collectDeclared);
  };
  collectDeclared(sf);

  const aliased = new Set<string>(); // renamed std hooks kept under their old name (local clash)
  const nodeAssertNames = new Set<string>(); // node:assert default import needed
  const helperNames = new Set<string>();
  const nodeTestNames = new Set<string>();

  for (const n of bdd) {
    if (!BDD_NAMES.has(n)) manual.push(`${fileName} unsupported bdd import ${n}`);
    const target = BDD_RENAMES[n] ?? n;
    if (target !== n && declared.has(target)) {
      aliased.add(n);
      nodeTestNames.add(`${target} as ${n}`);
    } else nodeTestNames.add(target);
  }
  for (const n of asserts) {
    if (n === "assert") nodeAssertNames.add("assert");
    else if (n === "assertFalse" || n === "assertExists" || n in ASSERT_METHODS || n in ASSERT_COMPARISONS) {
      nodeAssertNames.add("assert");
    } else if (ASSERT_HELPERS.has(n)) helperNames.add(n);
    else manual.push(`${fileName} unsupported assert import ${n}`);
  }
  for (const n of mocks) if (!MOCK_NAMES.has(n)) manual.push(`${fileName} unsupported mock import ${n}`);

  const importIds = new Set<ts.Node>();
  for (const imp of imports) {
    ts.forEachChild(imp, function walk(c) {
      importIds.add(c);
      ts.forEachChild(c, walk);
    });
  }

  const callOf = (id: ts.Identifier) => {
    const p = id.parent;
    return ts.isCallExpression(p) && p.expression === id ? p : undefined;
  };

  const needsParens = (e: ts.Expression) =>
    !(ts.isIdentifier(e) || ts.isPropertyAccessExpression(e) || ts.isElementAccessExpression(e) ||
      ts.isCallExpression(e) || ts.isParenthesizedExpression(e) || ts.isPrefixUnaryExpression(e));

  const visit = (n: ts.Node) => {
    if (importIds.has(n)) return;
    if (ts.isIdentifier(n)) {
      const name = n.text;
      if (expects.has(name) && ts.isPropertyAccessExpression(n.parent) && n.parent.expression === n) {
        manual.push(`${at(n)} expect.${n.parent.name.text} to rewrite by hand`);
      }
      const call = callOf(n);
      const isMember = ts.isPropertyAccessExpression(n.parent) && n.parent.name === n;
      if (!isMember && bdd.has(name) && name in BDD_RENAMES && !aliased.has(name)) {
        edits.push({ start: n.getStart(), end: n.getEnd(), text: BDD_RENAMES[name] });
      } else if (
        !isMember && asserts.has(name) &&
        (name === "assertFalse" || name === "assertExists" || name in ASSERT_METHODS || name in ASSERT_COMPARISONS)
      ) {
        if (!call) manual.push(`${at(n)} ${name} used as a value`);
        else if (name in ASSERT_COMPARISONS) {
          const [left, right, message] = call.arguments;
          if (!left || !right || call.arguments.length > 3) manual.push(`${at(n)} ${name} with unexpected arguments`);
          else {
            const operand = (e: ts.Expression) =>
              needsParens(e) && !ts.isLiteralExpression(e) ? `(${e.getText()})` : e.getText();
            const tail = message ? `, ${message.getText()}` : "";
            edits.push({
              start: call.getStart(),
              end: call.getEnd(),
              text: `assert.ok(${operand(left)} ${ASSERT_COMPARISONS[name]} ${operand(right)}${tail})`,
            });
            return;
          }
        } else if (name === "assertExists") {
          const [first] = call.arguments;
          edits.push({ start: n.getStart(), end: first.getStart(), text: "assert.ok(" });
          if (needsParens(first)) {
            edits.push({ start: first.getStart(), end: first.getStart(), text: "(" });
            edits.push({ start: first.getEnd(), end: first.getEnd(), text: ") != null" });
          } else edits.push({ start: first.getEnd(), end: first.getEnd(), text: " != null" });
        } else if (name === "assertFalse") {
          const [first] = call.arguments;
          if (!first) manual.push(`${at(n)} assertFalse without argument`);
          else {
            edits.push({ start: n.getStart(), end: first.getStart(), text: "assert.ok(!" });
            if (needsParens(first)) {
              edits.push({ start: first.getStart(), end: first.getStart(), text: "(" });
              edits.push({ start: first.getEnd(), end: first.getEnd(), text: ")" });
            }
          }
        } else {
          edits.push({ start: n.getStart(), end: n.getEnd(), text: `assert.${ASSERT_METHODS[name]}` });
          if (call.typeArguments) {
            edits.push({ start: n.getEnd(), end: source.indexOf("(", n.getEnd()), text: "" });
          }
        }
      } else if (!isMember && ASSERT_HELPERS.has(name) && asserts.has(name) && !call) {
        manual.push(`${at(n)} ${name} used as a value`);
      }
    }
    if (ts.isCallExpression(n) && ts.isIdentifier(n.expression) && expects.has(n.expression.text)) {
      if (convertExpect(n)) return;
    }
    ts.forEachChild(n, visit);
  };

  // expect(x).[not.]matcher(y) as a whole statement-level expression
  function convertExpect(expectCall: ts.CallExpression): boolean {
    let negate = false;
    let access = expectCall.parent;
    if (ts.isPropertyAccessExpression(access) && access.name.text === "rejects") {
      const toThrow = access.parent;
      if (
        ts.isPropertyAccessExpression(toThrow) && toThrow.name.text === "toThrow" &&
        ts.isCallExpression(toThrow.parent) &&
        expectCall.arguments[0]
      ) {
        const [expected] = toThrow.parent.arguments;
        helperNames.add("assertRejects");
        edits.push({
          start: toThrow.parent.getStart(),
          end: toThrow.parent.getEnd(),
          text: `assertRejects(() => ${expectCall.arguments[0].getText()}${expected ? `, ${expected.getText()}` : ""})`,
        });
        return true;
      }
    }
    if (ts.isPropertyAccessExpression(access) && access.name.text === "not") {
      negate = true;
      access = access.parent;
    }
    if (!ts.isPropertyAccessExpression(access) || !ts.isCallExpression(access.parent)) {
      manual.push(`${at(expectCall)} unsupported expect chain`);
      return false;
    }
    const matcher = access.name.text;
    const outer = access.parent;
    const subject = expectCall.arguments[0];
    const [arg] = outer.arguments;
    if (!subject) return false;
    const s = subject.getText();
    const a = arg?.getText();
    const cut = (text: string): boolean => {
      edits.push({ start: outer.getStart(), end: outer.getEnd(), text });
      nodeAssertNames.add("assert");
      return true;
    };
    if (negate) {
      if (matcher === "toContain") return cut(`assert.ok(!${wrap(subject, s)}.includes(${a}))`);
      manual.push(`${at(outer)} unsupported .not.${matcher}`);
      return false;
    }
    switch (matcher) {
      case "toBe":
        return cut(`assert.strictEqual(${s}, ${a})`);
      case "toEqual":
        return cut(`assert.deepStrictEqual(${s}, ${a})`);
      case "toBeDefined":
        return cut(`assert.notStrictEqual(${s}, undefined)`);
      case "toBeNull":
        return cut(`assert.strictEqual(${s}, null)`);
      case "toMatch":
        return cut(`assert.match(${s}, ${a})`);
      case "toContain":
        return cut(`assert.ok(${wrap(subject, s)}.includes(${a}))`);
      case "toBeGreaterThan":
        return cut(`assert.ok(${s} > ${a})`);
      case "toMatchObject":
        helperNames.add("assertObjectMatch");
        edits.push({ start: outer.getStart(), end: outer.getEnd(), text: `assertObjectMatch(${s}, ${a})` });
        return true;
      default:
        manual.push(`${at(outer)} unsupported matcher ${matcher}`);
        return false;
    }
  }

  const wrap = (e: ts.Expression, text: string) =>
    ts.isIdentifier(e) || ts.isPropertyAccessExpression(e) || ts.isElementAccessExpression(e) || ts.isCallExpression(e)
      ? text
      : `(${text})`;

  visit(sf);

  // imports already present (partially converted file): merged into the generated ones, not duplicated
  const existing = (match: (spec: string) => boolean) =>
    sf.statements.filter(
      (s): s is ts.ImportDeclaration =>
        ts.isImportDeclaration(s) && ts.isStringLiteral(s.moduleSpecifier) && match(s.moduleSpecifier.text),
    );
  const hasAssertImport = existing((m) => m === "node:assert/strict").some((s) =>
    s.importClause?.name?.text === "assert"
  );
  const merged = new Set<ts.ImportDeclaration>();
  const mergeLine = (match: (spec: string) => boolean, fallback: string, names: Set<string>): string | undefined => {
    if (!names.size) return undefined;
    let spec = fallback;
    for (const imp of existing(match)) {
      spec = (imp.moduleSpecifier as ts.StringLiteral).text;
      const nb = imp.importClause?.namedBindings;
      if (nb && ts.isNamedImports(nb)) { for (const el of nb.elements) names.add(el.getText()); }
      merged.add(imp);
    }
    return `import { ${[...names].sort().join(", ")} } from "${spec}";`;
  };

  const lines: string[] = [];
  if (nodeAssertNames.size && !hasAssertImport) lines.push(`import assert from "node:assert/strict";`);
  const testLine = mergeLine((m) => m === "node:test", "node:test", nodeTestNames);
  if (testLine) lines.push(testLine);
  const helperLine = mergeLine((m) => /\/lib\/test\/assert\.ts$/.test(m), "@/lib/test/assert.ts", helperNames);
  if (helperLine) lines.push(helperLine);
  const mockLine = mergeLine((m) => /\/lib\/test\/mock\.ts$/.test(m), "@/lib/test/mock.ts", new Set(mocks));
  if (mockLine) lines.push(mockLine);

  imports.forEach((imp, i) => {
    const start = imp.getStart();
    let end = imp.getEnd();
    if (source[end] === "\n") end++;
    edits.push({ start, end, text: i === 0 && lines.length ? lines.join("\n") + "\n" : "" });
  });
  for (const imp of merged) {
    let end = imp.getEnd();
    if (source[end] === "\n") end++;
    edits.push({ start: imp.getStart(), end, text: "" });
  }

  // drop overlapping edits (a nested expect replaced by its parent), apply from the end
  const sorted = edits.sort((x, y) => y.start - x.start || y.end - x.end);
  let text = source;
  let lastStart = Infinity;
  for (const e of sorted) {
    if (e.end > lastStart) continue;
    text = text.slice(0, e.start) + e.text + text.slice(e.end);
    lastStart = e.start;
  }
  return { text, changed: text !== source, manual };
}

function* walk(path: string): Generator<string> {
  if (statSync(path).isFile()) return yield path;
  for (const entry of readdirSync(path)) {
    if (entry === "node_modules" || entry === ".cache") continue;
    yield* walk(join(path, entry));
  }
}

const isTarget = (f: string) => /\.(spec|test)\.ts$/.test(f) || /\/(handlerMacro|macro)\.ts$/.test(f);

function main(args: string[]) {
  const dry = args.includes("--dry");
  const api = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
  const roots = args.filter((a) => !a.startsWith("--")).map((p) => resolve(p));
  const targets = roots.length ? roots : [join(api, "src"), join(api, "e2e")];
  const manual: string[] = [];
  let changed = 0;
  for (const root of targets) {
    for (const file of walk(root)) {
      if (
        !file.endsWith(".ts") || (!isTarget(file) && !readFileSync(file, "utf8").match(/"dep:(testing|assert|expect)/))
      ) {
        continue;
      }
      const result = convert(file, readFileSync(file, "utf8"));
      manual.push(...result.manual);
      if (!result.changed) continue;
      changed++;
      if (!dry) writeFileSync(file, result.text);
    }
  }
  console.log(`${changed} file(s) ${dry ? "would be " : ""}converted`);
  if (manual.length) console.log("manual:\n" + manual.map((m) => `  ${m}`).join("\n"));
}

if (import.meta.main) main(process.argv.slice(2));
