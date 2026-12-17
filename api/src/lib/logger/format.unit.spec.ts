import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, it } from "node:test";
import { logger, setupLogger } from "./index.ts";

// Contrat avec la collecte des journaux : une ligne JSON par appel, sur stdout, champs et ordre figés.
describe("logger : format de sortie", () => {
  const lines: string[] = [];
  const original = console.log;

  beforeEach(() => {
    lines.length = 0;
    console.log = (...a: unknown[]) => void lines.push(a.join(" "));
    setupLogger("DEBUG");
  });
  afterEach(() => {
    console.log = original;
  });

  const keys = (line: string) => Object.keys(JSON.parse(line));

  it("message seul : level, datetime (ms), message ; pas de clé args", () => {
    logger.info("hello");
    assert.deepStrictEqual(lines.length, 1);
    assert.match(lines[0], /^\{"level":"INFO","datetime":\d{13},"message":"hello"\}$/);
  });

  it("noms de niveaux", () => {
    logger.debug("a");
    logger.info("a");
    logger.warn("a");
    logger.error("a");
    logger.log("a");
    assert.deepStrictEqual(lines.map((l) => JSON.parse(l).level), ["DEBUG", "INFO", "WARN", "ERROR", "DEBUG"]);
  });

  it("un seul argument : args = la valeur ; plusieurs : tableau", () => {
    logger.info("m", { a: 1, b: [1, 2] });
    logger.info("m", "x");
    logger.info("m", 1, "b", null);
    assert.deepStrictEqual(keys(lines[0]), ["level", "datetime", "message", "args"]);
    assert.deepStrictEqual(JSON.parse(lines[0]).args, { a: 1, b: [1, 2] });
    assert.deepStrictEqual(JSON.parse(lines[1]).args, "x");
    assert.deepStrictEqual(JSON.parse(lines[2]).args, [1, "b", null]);
  });

  it("message non chaîne : sérialisé comme std/log", () => {
    logger.info({ a: "x", b: { c: 1 } } as unknown as string);
    logger.info(42 as unknown as string);
    logger.info(null as unknown as string);
    logger.info(undefined as unknown as string);
    logger.info((() => "depuis fonction") as unknown as string);
    assert.deepStrictEqual(
      lines.map((l) => JSON.parse(l).message),
      ['{"a":"x","b":{"c":1}}', "42", "null", "undefined", "depuis fonction"],
    );
  });

  it("message Error : stack", () => {
    const e = new Error("boom");
    logger.error(e as unknown as string);
    assert.deepStrictEqual(JSON.parse(lines[0]).message, e.stack);
  });

  it("retourne le message", () => {
    assert.deepStrictEqual(logger.info("ret"), "ret");
  });

  it("filtre sous le niveau configuré", () => {
    setupLogger("INFO");
    logger.debug("non");
    logger.info("oui");
    assert.deepStrictEqual(lines.map((l) => JSON.parse(l).message), ["oui"]);
    setupLogger("ERROR");
    logger.warn("non");
    logger.error("oui");
    assert.deepStrictEqual(lines.map((l) => JSON.parse(l).message), ["oui", "oui"]);
  });

  it("args avec Error : sérialisation JSON standard", () => {
    logger.info("m", new Error("x"));
    assert.deepStrictEqual(JSON.parse(lines[0]).args, {});
  });
});
