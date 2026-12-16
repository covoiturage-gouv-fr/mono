/**
 * Codemod: ILOS decorators -> static fields.
 *
 *   @handler({ service: "x" })                 class A {
 *   class A {                          =>        static readonly ilos = handler({ service: "x" });
 *     constructor(private b: B) {}               static readonly inject = [B] as const;
 *                                                constructor(private b: B) {}
 *
 * Constructor tokens come from the parameter type annotations (what emitDecoratorMetadata used
 * to emit) or from a parameter `@inject(token)`. Classes with a parameter whose type is not a
 * class (interface, union, primitive...) are left untouched and reported for a manual fix.
 *
 * Idempotent: only decorated classes are rewritten. Rerun after a rebase to convert new code.
 * Resolves `@/` and `#/` (package.json imports) to src/, so it also runs after the portable imports.
 *
 * Extensions are built by ExtensionRegistry with their config, never injected: no `inject`.
 *
 * Usage, from api/ (runtime-agnostic: node: modules only):
 *   deno run --no-lock --allow-read=. --allow-env --allow-write=src,e2e --allow-run \
 *     scripts/codemods/ilos-static-meta.ts [--dry-run] [paths...]
 */
// deno-lint-ignore no-import-prefix -- dev-only tool, exact version pinned outside deno.jsonc
import ts from "npm:typescript@6.0.3";
import { spawnSync } from "node:child_process";
import { readdir, stat, writeFile } from "node:fs/promises";
import { dirname, join, relative, resolve } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

const BUILDERS = new Set([
  "handler",
  "provider",
  "middleware",
  "command",
  "serviceProvider",
  "kernel",
  "extension",
  "injectable",
  "lib",
]);
const LEGACY_MODULE = /\/ilos\/common\/Decorators\.ts$/;

type Edit = { start: number; end: number; text: string };
type Report = { file: string; line: number; message: string };

const argv = process.argv.slice(2);
const args = argv.filter((a) => !a.startsWith("--"));
const dryRun = argv.includes("--dry-run");
const apiDir = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
const roots = (args.length ? args : ["src", "e2e"]).map((p) => resolve(apiDir, p));

const files: string[] = [];
for (const root of roots) {
  if ((await stat(root)).isFile()) {
    files.push(root);
    continue;
  }
  for (const entry of await readdir(root, { recursive: true, withFileTypes: true })) {
    if (entry.isFile() && entry.name.endsWith(".ts")) files.push(join(entry.parentPath, entry.name));
  }
}

const options: ts.CompilerOptions = {
  target: ts.ScriptTarget.ESNext,
  module: ts.ModuleKind.ESNext,
  moduleResolution: ts.ModuleResolutionKind.Bundler,
  allowImportingTsExtensions: true,
  experimentalDecorators: true,
  noEmit: true,
  skipLibCheck: true,
  types: [],
};
const host = ts.createCompilerHost(options, true);
host.resolveModuleNameLiterals = (literals, containingFile) =>
  literals.map(({ text }) => {
    const target = text.startsWith("@/") || text.startsWith("#/")
      ? join(apiDir, "src", text.slice(2))
      : text.startsWith(".")
      ? resolve(dirname(containingFile), text)
      : null;
    return target && target.endsWith(".ts") && host.fileExists(target)
      ? { resolvedModule: { resolvedFileName: target, extension: ts.Extension.Ts } }
      : { resolvedModule: undefined };
  });
const program = ts.createProgram(files, options, host);
const checker = program.getTypeChecker();

const reports: Report[] = [];
const changed: string[] = [];

function report(sf: ts.SourceFile, node: ts.Node, message: string) {
  const { line } = sf.getLineAndCharacterOfPosition(node.getStart(sf));
  reports.push({ file: relative(apiDir, sf.fileName), line: line + 1, message });
}

// Local name -> imported name, for `import { serviceProvider as foo }`.
function importedNames(sf: ts.SourceFile): Map<string, string> {
  const names = new Map<string, string>();
  for (const stmt of sf.statements) {
    const bindings = ts.isImportDeclaration(stmt) ? stmt.importClause?.namedBindings : undefined;
    if (bindings && ts.isNamedImports(bindings)) {
      for (const el of bindings.elements) names.set(el.name.text, (el.propertyName ?? el.name).text);
    }
  }
  return names;
}

function isClassValue(node: ts.EntityName): boolean {
  let symbol = checker.getSymbolAtLocation(node);
  if (symbol && symbol.flags & ts.SymbolFlags.Alias) symbol = checker.getAliasedSymbol(symbol);
  return !!symbol && !!(symbol.flags & ts.SymbolFlags.Class);
}

function rootIdentifier(node: ts.EntityName | ts.Expression): ts.Identifier | undefined {
  if (ts.isIdentifier(node)) return node;
  if (ts.isQualifiedName(node)) return rootIdentifier(node.left);
  if (ts.isPropertyAccessExpression(node)) return rootIdentifier(node.expression);
  return undefined;
}

// noImplicitOverride: a static field shadowing the base class one needs `override`.
function baseStatic(cls: ts.ClassLikeDeclaration, field: string): boolean {
  const base = cls.heritageClauses?.find((h) => h.token === ts.SyntaxKind.ExtendsKeyword)?.types[0];
  return !!base && !!checker.getTypeAtLocation(base.expression).getProperty(field);
}

// Removes the node and the whitespace up to the next token.
function removal(sf: ts.SourceFile, node: ts.Node): Edit {
  const start = node.getStart(sf);
  let end = node.getEnd();
  while (end < sf.text.length && /\s/.test(sf.text[end])) end++;
  return { start, end, text: "" };
}

function convertClass(
  sf: ts.SourceFile,
  cls: ts.ClassLikeDeclaration,
  names: Map<string, string>,
  edits: Edit[],
  valueTokens: Set<string>,
): void {
  const decorators = ts.getDecorators(cls) ?? [];
  if (decorators.length === 0) return;
  const label = cls.name?.text ?? "<anonymous>";
  if (decorators.length > 1) return report(sf, cls, `${label}: several class decorators`);
  const [decorator] = decorators;
  const call = decorator.expression;
  const callee = ts.isCallExpression(call) ? call.expression : call;
  if (!ts.isIdentifier(callee) || !BUILDERS.has(names.get(callee.text) ?? callee.text)) {
    return report(sf, decorator, `${label}: unsupported decorator ${callee.getText(sf)}`);
  }
  for (const member of cls.members) {
    if (ts.getDecorators(member as ts.HasDecorators)?.length) {
      return report(sf, member, `${label}: member decorators are not supported`);
    }
  }

  const tokens: string[] = [];
  const paramEdits: Edit[] = [];
  const ctor = cls.members.find((m): m is ts.ConstructorDeclaration => ts.isConstructorDeclaration(m) && !!m.body);
  const isExtension = (names.get(callee.text) ?? callee.text) === "extension";
  for (const param of isExtension ? [] : ctor?.parameters ?? []) {
    const paramDecorators = ts.getDecorators(param) ?? [];
    const inject = paramDecorators.find((d) =>
      ts.isCallExpression(d.expression) && ts.isIdentifier(d.expression.expression) &&
      (names.get(d.expression.expression.text) ?? d.expression.expression.text) === "inject"
    );
    if (paramDecorators.length > (inject ? 1 : 0)) {
      return report(sf, param, `${label}: unsupported parameter decorator`);
    }
    if (inject) {
      const token = (inject.expression as ts.CallExpression).arguments[0];
      tokens.push(token.getText(sf));
      const root = rootIdentifier(token);
      if (root) valueTokens.add(root.text);
      paramEdits.push(removal(sf, inject));
      continue;
    }
    const type = param.type;
    if (!type || !ts.isTypeReferenceNode(type) || !isClassValue(type.typeName)) {
      return report(
        sf,
        param,
        `${label}: parameter ${param.name.getText(sf)}: ${type?.getText(sf) ?? "untyped"} is not a class`,
      );
    }
    tokens.push(type.typeName.getText(sf));
    const root = rootIdentifier(type.typeName);
    if (root) valueTokens.add(root.text);
  }

  const openBrace = cls.members.pos;
  const memberIndent = cls.members.length
    ? " ".repeat(sf.getLineAndCharacterOfPosition(cls.members[0].getStart(sf)).character)
    : " ".repeat(sf.getLineAndCharacterOfPosition(cls.getStart(sf)).character + 2);
  const builder = ts.isCallExpression(call) ? call.getText(sf) : `${call.getText(sf)}()`;
  const mod = (field: string) => (baseStatic(cls, field) ? "static override readonly" : "static readonly");
  let fields = `\n${memberIndent}${mod("ilos")} ilos = ${builder};`;
  if (tokens.length) fields += `\n${memberIndent}${mod("inject")} inject = [${tokens.join(", ")}] as const;`;
  if (cls.members.length) fields += "\n";

  edits.push(removal(sf, decorator), { start: openBrace, end: openBrace, text: fields }, ...paramEdits);
}

// `import type { A }` / `import { type A }` -> value import for the tokens now used at runtime.
function valueImports(sf: ts.SourceFile, tokens: Set<string>, edits: Edit[]) {
  for (const stmt of sf.statements) {
    if (!ts.isImportDeclaration(stmt) || !stmt.importClause) continue;
    const clause = stmt.importClause;
    const bindings = clause.namedBindings;
    if (!bindings || !ts.isNamedImports(bindings)) continue;
    const used = bindings.elements.filter((el) => tokens.has(el.name.text));
    if (!used.length) continue;
    if (clause.isTypeOnly) {
      if (used.length === bindings.elements.length) {
        const typeKeyword = clause.getFirstToken(sf)!;
        edits.push(removal(sf, typeKeyword));
      } else {
        for (const el of used) {
          const comma = sf.text.slice(el.getEnd()).match(/^\s*,\s*/)?.[0] ?? "";
          edits.push({ start: el.getStart(sf), end: el.getEnd() + comma.length, text: "" });
        }
        const names = used.map((el) => el.getText(sf)).join(", ");
        edits.push({
          start: stmt.getEnd(),
          end: stmt.getEnd(),
          text: `\nimport { ${names} } from ${stmt.moduleSpecifier.getText(sf)};`,
        });
      }
    } else {
      for (const el of used.filter((el) => el.isTypeOnly)) {
        edits.push({ start: el.getStart(sf), end: el.name.getStart(sf), text: "" });
      }
    }
  }
}

// Drops the `inject` import once no parameter decorator uses it, renames the legacy module.
function cleanImports(sf: ts.SourceFile, text: string): string {
  const out = ts.createSourceFile(sf.fileName, text, ts.ScriptTarget.ESNext, true);
  const edits: Edit[] = [];
  const injectUsed = (node: ts.Node): boolean =>
    (ts.isCallExpression(node) && ts.isIdentifier(node.expression) && node.expression.text === "inject") ||
    !!ts.forEachChild(node, injectUsed);
  for (const stmt of out.statements) {
    if (!ts.isImportDeclaration(stmt)) continue;
    const spec = stmt.moduleSpecifier as ts.StringLiteral;
    if (LEGACY_MODULE.test(spec.text)) {
      edits.push({
        start: spec.getStart(out),
        end: spec.getEnd(),
        text: JSON.stringify(spec.text.replace(/Decorators\.ts$/, "meta.ts")),
      });
    }
    const bindings = stmt.importClause?.namedBindings;
    if (!bindings || !ts.isNamedImports(bindings)) continue;
    const inject = bindings.elements.find((el) => el.name.text === "inject" && !el.propertyName);
    if (!inject || out.statements.some((s) => s !== stmt && injectUsed(s))) continue;
    const comma = out.text.slice(inject.getEnd()).match(/^\s*,\s*/)?.[0] ?? "";
    edits.push({ start: inject.getStart(out), end: inject.getEnd() + comma.length, text: "" });
  }
  return apply(out.text, edits);
}

function apply(text: string, edits: Edit[]): string {
  return edits
    .sort((a, b) => b.start - a.start || b.end - a.end)
    .reduce((acc, e) => acc.slice(0, e.start) + e.text + acc.slice(e.end), text);
}

for (const file of files) {
  const sf = program.getSourceFile(file);
  if (!sf) continue;
  const names = importedNames(sf);
  const edits: Edit[] = [];
  const valueTokens = new Set<string>();
  const visit = (node: ts.Node) => {
    if (ts.isClassDeclaration(node) || ts.isClassExpression(node)) {
      convertClass(sf, node, names, edits, valueTokens);
    }
    ts.forEachChild(node, visit);
  };
  visit(sf);
  const legacyImport = sf.statements.some((s) =>
    ts.isImportDeclaration(s) && LEGACY_MODULE.test((s.moduleSpecifier as ts.StringLiteral).text)
  );
  const injectImport = sf.statements.some((s) =>
    ts.isImportDeclaration(s) && /\/ilos\/common\//.test((s.moduleSpecifier as ts.StringLiteral).text) &&
    s.importClause?.namedBindings && ts.isNamedImports(s.importClause.namedBindings) &&
    s.importClause.namedBindings.elements.some((el) => el.name.text === "inject")
  );
  if (!edits.length && !legacyImport && !injectImport) continue;
  valueImports(sf, valueTokens, edits);
  const text = cleanImports(sf, apply(sf.text, edits));
  if (text === sf.text) continue;
  changed.push(file);
  if (!dryRun) await writeFile(file, text);
}

if (changed.length && !dryRun) {
  const fmt = spawnSync("deno", ["fmt", "--quiet", ...changed], { cwd: apiDir });
  if (fmt.status !== 0) console.log("deno fmt failed: format the converted files");
}
for (const file of changed) console.log(`converted ${relative(apiDir, file)}`);
for (const r of reports) console.log(`MANUAL ${r.file}:${r.line} ${r.message}`);
console.log(`${changed.length} file(s) converted, ${reports.length} manual fix(es)`);
