/**
 * Codemod: erasable TypeScript syntax (Node native type stripping, `verbatimModuleSyntax`).
 *
 *   constructor(private b: B, readonly c = 1) {}   =>   private b: B;
 *                                                       readonly c: number;
 *                                                       constructor(b: B, c = 1) { this.b = b; this.c = c; }
 *
 *   import { A, type B } ...                       =>   type-only specifiers get `type`; `import type` if all are.
 *   export { A } from "./a.ts"                     =>   `export type { A }` likewise.
 *
 * `@/` and `#/` specifiers resolve to src/.
 * Assignments go right after `super(...)` (or first in the body): same order as the TS emit, so the
 * runtime semantics are unchanged. A specifier is a type when the checker resolves it to a symbol
 * without value meaning; when it cannot be resolved (npm:, jsr:, dep:*), it is a type if every
 * reference in the file sits in a type position. Names used in `static readonly inject` stay values.
 *
 * Remaining non-erasable syntax (enum, value namespace, `import x = require`, `export =`, decorators)
 * is only reported. Idempotent: rerun after a rebase to convert new code.
 *
 * Usage, from api/ (runtime-agnostic: node: modules only):
 *   deno run --no-lock --allow-read=. --allow-env --allow-write=src,e2e --allow-run \
 *     scripts/codemods/erasable-syntax.ts [--dry-run] [paths...]
 */
// deno-lint-ignore no-import-prefix -- dev-only tool, exact version pinned outside deno.jsonc
import ts from "npm:typescript@6.0.3";
import { spawnSync } from "node:child_process";
import { readdir, stat, writeFile } from "node:fs/promises";
import { dirname, join, relative, resolve } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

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
const stats = { paramProps: 0, classes: 0, importSpecifiers: 0, exportSpecifiers: 0 };

function report(sf: ts.SourceFile, node: ts.Node, message: string) {
  const { line } = sf.getLineAndCharacterOfPosition(node.getStart(sf));
  reports.push({ file: relative(apiDir, sf.fileName), line: line + 1, message });
}

function apply(text: string, edits: Edit[]): string {
  return edits
    .sort((a, b) => b.start - a.start || b.end - a.end)
    .reduce((acc, e) => acc.slice(0, e.start) + e.text + acc.slice(e.end), text);
}

const column = (sf: ts.SourceFile, pos: number) => sf.getLineAndCharacterOfPosition(pos).character;

// ---- parameter properties -------------------------------------------------------------------

const PARAM_MODIFIERS = new Set([
  ts.SyntaxKind.PublicKeyword,
  ts.SyntaxKind.PrivateKeyword,
  ts.SyntaxKind.ProtectedKeyword,
  ts.SyntaxKind.ReadonlyKeyword,
  ts.SyntaxKind.OverrideKeyword,
]);

const paramModifiers = (p: ts.ParameterDeclaration) =>
  (ts.getModifiers(p) ?? []).filter((m) => PARAM_MODIFIERS.has(m.kind));

function isSuperCall(stmt: ts.Statement): boolean {
  return ts.isExpressionStatement(stmt) && ts.isCallExpression(stmt.expression) &&
    stmt.expression.expression.kind === ts.SyntaxKind.SuperKeyword;
}

// Parent constructors calling `this.x()` see child fields undefined: informative, the TS emit is identical.
function parentCallsThis(cls: ts.ClassLikeDeclaration): boolean {
  const base = cls.heritageClauses?.find((h) => h.token === ts.SyntaxKind.ExtendsKeyword)?.types[0];
  if (!base) return false;
  const decl = checker.getTypeAtLocation(base.expression).getSymbol()?.declarations?.find(ts.isClassLike);
  const ctor = decl?.members.find((m): m is ts.ConstructorDeclaration => ts.isConstructorDeclaration(m) && !!m.body);
  if (!ctor?.body) return false;
  const calls = (n: ts.Node): boolean =>
    (ts.isCallExpression(n) && ts.isPropertyAccessExpression(n.expression) &&
      n.expression.expression.kind === ts.SyntaxKind.ThisKeyword) || !!ts.forEachChild(n, calls);
  return calls(ctor.body);
}

function convertClass(sf: ts.SourceFile, cls: ts.ClassLikeDeclaration, edits: Edit[]): void {
  const ctor = cls.members.find((m): m is ts.ConstructorDeclaration => ts.isConstructorDeclaration(m) && !!m.body);
  const props = (ctor?.parameters ?? []).filter((p) => paramModifiers(p).length);
  if (!ctor?.body || !props.length) return;
  const label = cls.name?.text ?? "<anonymous>";
  const hasBase = !!cls.heritageClauses?.some((h) => h.token === ts.SyntaxKind.ExtendsKeyword);
  const superCall = ctor.body.statements.find(isSuperCall);
  if (hasBase && !superCall) return report(sf, ctor, `${label}: extends without a top-level super() call`);
  if (props.some((p) => !ts.isIdentifier(p.name))) return report(sf, ctor, `${label}: destructured parameter property`);

  const first =
    cls.members.find((m) =>
      !(ts.isPropertyDeclaration(m) && ts.getModifiers(m)?.some((x) => x.kind === ts.SyntaxKind.StaticKeyword))
    ) ??
      ctor;
  const comment = ts.getLeadingCommentRanges(sf.text, first.getFullStart())?.[0];
  const at = comment ? comment.pos : first.getStart(sf);
  const indent = " ".repeat(column(sf, ctor.getStart(sf)));
  const fields: string[] = [];
  const assigns: string[] = [];
  for (const p of props) {
    const name = (p.name as ts.Identifier).text;
    let type = p.type?.getText(sf);
    if (!type) {
      type = checker.typeToString(checker.getTypeAtLocation(p), undefined, ts.TypeFormatFlags.NoTruncation);
      report(sf, p, `${label}.${name}: type inferred from the initialiser (${type}), check it`);
    }
    const mods = paramModifiers(p).map((m) => m.getText(sf)).join(" ");
    fields.push(`${mods} ${name}${p.questionToken ? "?" : ""}: ${type};`);
    assigns.push(`this.${name} = ${name};`);
    edits.push({ start: p.getStart(sf), end: p.name.getStart(sf), text: "" });
  }
  edits.push({ start: at, end: at, text: fields.map((f) => f + `\n${indent}`).join("") });
  const body = `\n${indent}  ${assigns.join(`\n${indent}  `)}`;
  const anchor = superCall ? superCall.getEnd() : ctor.body.statements.pos;
  edits.push({ start: anchor, end: anchor, text: body });
  stats.paramProps += props.length;
  stats.classes++;
  if (parentCallsThis(cls)) {
    report(sf, cls, `${label}: parent constructor calls this.*(): child fields are set after super(), as before`);
  }
}

// ---- type-only imports / exports ------------------------------------------------------------

function resolveSymbol(symbol: ts.Symbol | undefined): ts.Symbol | undefined {
  if (!symbol) return undefined;
  const target = symbol.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(symbol) : symbol;
  return target.declarations?.length ? target : undefined;
}

// A class re-exported with `export type { C }` is a type for its importers.
function typeOnlyAlias(symbol: ts.Symbol | undefined): boolean {
  for (let s = symbol; s && s.flags & ts.SymbolFlags.Alias; s = checker.getImmediateAliasedSymbol(s)) {
    const decl = s.declarations?.[0];
    if (
      decl && (ts.isImportSpecifier(decl) || ts.isExportSpecifier(decl)) && decl !== symbol?.declarations?.[0] &&
      (decl.isTypeOnly || (ts.isExportSpecifier(decl) && decl.parent.parent.isTypeOnly))
    ) return true;
  }
  return false;
}

function inTypePosition(id: ts.Identifier): boolean {
  for (let n: ts.Node = id; n.parent; n = n.parent) {
    const p = n.parent;
    if (ts.isHeritageClause(p)) {
      return p.token === ts.SyntaxKind.ImplementsKeyword || ts.isInterfaceDeclaration(p.parent);
    }
    if (ts.isTypeNode(p) && !ts.isExpressionWithTypeArguments(p)) return true;
    if (ts.isExpressionWithTypeArguments(p)) continue;
    if (!ts.isQualifiedName(p) && !ts.isPropertyAccessExpression(p)) return false;
    if (ts.isPropertyAccessExpression(p) && p.expression !== n) return false;
  }
  return false;
}

function onlyTypeReferences(sf: ts.SourceFile, name: string): boolean {
  let refs = 0;
  let allTypes = true;
  const visit = (n: ts.Node) => {
    if (ts.isImportDeclaration(n) || ts.isImportEqualsDeclaration(n)) return;
    if (
      ts.isIdentifier(n) && n.text === name && !(ts.isPropertyAccessExpression(n.parent) && n.parent.name === n) &&
      !(ts.isQualifiedName(n.parent) && n.parent.right === n)
    ) {
      refs++;
      if (!inTypePosition(n)) allTypes = false;
    }
    ts.forEachChild(n, visit);
  };
  visit(sf);
  return refs > 0 && allTypes;
}

function isTypeSpecifier(sf: ts.SourceFile, spec: ts.ImportSpecifier | ts.ExportSpecifier): boolean {
  const local = spec.name.text;
  if (ts.isExportSpecifier(spec)) {
    const local = checker.getExportSpecifierLocalTargetSymbol(spec);
    const symbol = resolveSymbol(local);
    if (typeOnlyAlias(local)) return true;
    if (symbol) return !(symbol.flags & ts.SymbolFlags.Value);
    return false;
  }
  const alias = checker.getSymbolAtLocation(spec.name);
  const symbol = resolveSymbol(alias);
  if (typeOnlyAlias(alias)) return true;
  if (symbol) return !(symbol.flags & ts.SymbolFlags.Value);
  return onlyTypeReferences(sf, local);
}

function markTypes(sf: ts.SourceFile, edits: Edit[]): void {
  const typeImports = new Set<string>();
  for (const stmt of sf.statements) {
    const clause = ts.isImportDeclaration(stmt) ? stmt.importClause : undefined;
    const bindings = clause?.namedBindings;
    if (!clause || clause.isTypeOnly) continue;
    if (clause.phaseModifier) continue;
    if (!bindings || !ts.isNamedImports(bindings)) continue;
    const pending = bindings.elements.filter((el) => !el.isTypeOnly && isTypeSpecifier(sf, el));
    for (const el of bindings.elements) if (el.isTypeOnly) typeImports.add(el.name.text);
    for (const el of pending) typeImports.add(el.name.text);
    if (!pending.length) continue;
    stats.importSpecifiers += pending.length;
    if (!clause.name && pending.length === bindings.elements.length) {
      edits.push({ start: clause.getStart(sf), end: clause.getStart(sf), text: "type " });
    } else {
      for (const el of pending) edits.push({ start: el.getStart(sf), end: el.getStart(sf), text: "type " });
    }
  }
  for (const stmt of sf.statements) {
    if (!ts.isExportDeclaration(stmt) || stmt.isTypeOnly) continue;
    const bindings = stmt.exportClause;
    if (!bindings || !ts.isNamedExports(bindings)) continue;
    const pending = bindings.elements.filter((el) => {
      if (el.isTypeOnly) return false;
      const target = (el.propertyName ?? el.name).text;
      return !stmt.moduleSpecifier && typeImports.has(target) ? true : isTypeSpecifier(sf, el);
    });
    if (!pending.length) continue;
    stats.exportSpecifiers += pending.length;
    if (pending.length === bindings.elements.length) {
      edits.push({ start: bindings.getStart(sf), end: bindings.getStart(sf), text: "type " });
    } else {
      for (const el of pending) edits.push({ start: el.getStart(sf), end: el.getStart(sf), text: "type " });
    }
  }
}

// ---- report-only ----------------------------------------------------------------------------

function scan(sf: ts.SourceFile): void {
  const visit = (n: ts.Node) => {
    if (ts.isEnumDeclaration(n) && !(ts.getCombinedModifierFlags(n) & ts.ModifierFlags.Ambient)) {
      report(sf, n, `enum ${n.name.text}`);
    } else if (ts.isModuleDeclaration(n) && ts.getCombinedModifierFlags(n) & ts.ModifierFlags.Ambient) {
      return;
    } else if (ts.isModuleDeclaration(n) && ts.isModuleBlock(n.body ?? n)) {
      const instantiated = (n.body as ts.ModuleBlock).statements.some((s) =>
        !ts.isInterfaceDeclaration(s) && !ts.isTypeAliasDeclaration(s)
      );
      if (instantiated) report(sf, n, `namespace ${n.name.getText(sf)} with values`);
    } else if (ts.isImportEqualsDeclaration(n) && ts.isExternalModuleReference(n.moduleReference)) {
      report(sf, n, "import = require");
    } else if (ts.isExportAssignment(n) && n.isExportEquals) {
      report(sf, n, "export =");
    } else if (ts.canHaveDecorators(n) && ts.getDecorators(n)?.length) {
      report(sf, n, "decorator left");
    } else if (ts.isTypeAssertionExpression(n)) {
      report(sf, n, "angle-bracket assertion (supported by the stripper, check)");
    } else if (ts.isParameter(n) && paramModifiers(n).length && !ts.isConstructorDeclaration(n.parent)) {
      report(sf, n, "parameter modifier outside a constructor");
    }
    ts.forEachChild(n, visit);
  };
  visit(sf);
}

for (const file of files) {
  const sf = program.getSourceFile(file);
  if (!sf) continue;
  const edits: Edit[] = [];
  const visit = (node: ts.Node) => {
    if (ts.isClassDeclaration(node) || ts.isClassExpression(node)) convertClass(sf, node, edits);
    ts.forEachChild(node, visit);
  };
  visit(sf);
  markTypes(sf, edits);
  scan(sf);
  if (!edits.length) continue;
  const text = apply(sf.text, edits);
  changed.push(file);
  if (!dryRun) await writeFile(file, text);
}

if (changed.length && !dryRun) {
  const fmt = spawnSync("deno", ["fmt", "--quiet", ...changed], { cwd: apiDir });
  if (fmt.status !== 0) console.log("deno fmt failed: format the converted files");
}
for (const file of changed) console.log(`converted ${relative(apiDir, file)}`);
for (const r of reports) console.log(`REPORT ${r.file}:${r.line} ${r.message}`);
console.log(
  `${changed.length} file(s) converted: ${stats.paramProps} parameter propert(ies) in ${stats.classes} class(es), ` +
    `${stats.importSpecifiers} import and ${stats.exportSpecifiers} export specifier(s) marked, ${reports.length} report(s)`,
);
