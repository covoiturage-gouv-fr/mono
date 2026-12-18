import "./env.ts";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { InvalidArgumentError } from "commander";
import { InvalidParamsException } from "#/ilos/common/index.ts";
import { coerceDate, coerceInt, coerceIntList } from "#/ilos/cli/helpers/coerce.ts";
import { safeCompare } from "#/lib/crypto/safeCompare.ts";
import { formatRange, tryParseRange } from "#/lib/semver/index.ts";
import {
  bestOf,
  elapsed,
  fuzzRuns,
  fuzzSeed,
  NASTY_NUMBERS,
  NASTY_STRINGS,
  randomString,
  Rng,
} from "#/lib/test/fuzz.ts";
import { castUserStringToUTC, toTzString } from "#/pdc/helpers/dates.helper.ts";
import { getTzFromLon } from "#/pdc/helpers/geo.helper.ts";
import { sanitize } from "#/pdc/helpers/string.helper.ts";
import { dateCast } from "#/pdc/providers/validator/keywords/cast/dateCast.ts";
import { coordinatesKeyword } from "#/pdc/providers/validator/keywords/coordinatesKeyword.ts";
import { formatPhone, formatPhoneTrunc, isValidPhone, isValidPhoneTrunc } from "#/pdc/providers/validator/lib/phone.ts";

const RUNS = fuzzRuns(2_000);
// Large : une machine chargée ne doit pas faire échouer la CI ; un retour arrière dépasse de loin.
const MAX_MS = 250;

const isValidDate = (d: unknown) => d instanceof Date && !Number.isNaN(d.getTime());

function strings(rng: Rng): string {
  switch (rng.int(0, 5)) {
    case 0:
      return rng.pick(NASTY_STRINGS);
    case 1:
      return String(rng.pick(NASTY_NUMBERS));
    case 2:
      return `${rng.int(0, 9999)}-${rng.int(0, 19)}-${rng.int(0, 39)}`.replace(/\b(\d)\b/g, "0$1");
    case 3:
      return `${rng.int(1900, 2100)}-${String(rng.int(1, 12)).padStart(2, "0")}-${
        String(rng.int(1, 31)).padStart(2, "0")
      }T${String(rng.int(0, 24)).padStart(2, "0")}:${String(rng.int(0, 60)).padStart(2, "0")}:00${
        rng.pick(["Z", "+01:00", "+02:00", "-14:00", "+25:00", ""])
      }`;
    case 4:
      return rng.pick(["+33", "0", "00", "+590", "+262", ""]) + String(rng.int(0, 1e9)).repeat(rng.int(1, 3));
    default:
      return randomString(rng, rng.int(0, 64));
  }
}

// Chaque helper : jamais d'exception hors contrat, résultat cohérent, temps borné.
function fuzz(label: string, property: (input: string) => void, todo?: string) {
  it(label, { todo }, () => {
    const rng = new Rng(fuzzSeed() ^ label.length * 31337);
    // 1er appel hors chrono : initialisation ICU/Intl à froid
    elapsed(() => property("2024-01-01"));
    for (let i = 0; i < RUNS; i++) {
      const input = strings(rng);
      const [, ms, error] = bestOf(() => property(input), MAX_MS);
      if (error) assert.fail(`${label}(${JSON.stringify(input)}) : ${(error as Error).message}`);
      assert(ms < MAX_MS, `${label}(${JSON.stringify(input).slice(0, 80)}) : ${Math.round(ms)} ms`);
    }
  });
}

describe("fuzz des helpers de parsing", () => {
  fuzz("castUserStringToUTC : date valide ou InvalidParamsException", (s) => {
    try {
      assert(isValidDate(castUserStringToUTC(s)), s);
    } catch (e) {
      if (!(e instanceof InvalidParamsException)) throw e;
    }
  });

  fuzz("toTzString ne lève pas", (s) => void toTzString(s));

  fuzz("dateCast : date valide ou erreur", (s) => {
    for (const cast of [dateCast(), dateCast(true)]) {
      try {
        assert(isValidDate(cast(s)));
      } catch (e) {
        if (e instanceof assert.AssertionError) throw e;
      }
    }
  });

  fuzz("téléphone : validation sans exception, formatage seulement si valide", (s) => {
    if (isValidPhone(s)) assert.match(formatPhone(s), /^\+\d+$/);
    if (isValidPhoneTrunc(s)) assert.match(formatPhoneTrunc(s), /^\+\d+$/);
  });

  fuzz("sanitize : sans exception, longueur bornée", (s) => {
    assert(sanitize(s, 64).length <= 64);
  });

  fuzz("tryParseRange (version de l'URL) : sans exception", (s) => {
    const r = tryParseRange(s);
    if (r) formatRange(r);
  });

  fuzz("safeCompare : sans exception", (s) => void safeCompare(s, s.slice(1)));

  fuzz("CLI coerceInt : entier sûr ou InvalidArgumentError", (s) => {
    try {
      assert(Number.isSafeInteger(coerceInt(s)), s);
    } catch (e) {
      if (!(e instanceof InvalidArgumentError)) throw e;
    }
  });

  fuzz("CLI coerceIntList : entiers sûrs", (s) => {
    for (const n of coerceIntList(s)) assert(Number.isSafeInteger(n), `${n}`);
  });

  fuzz("CLI coerceDate : null ou date valide", (s) => {
    const d = coerceDate(s);
    assert(d === null || isValidDate(d));
  });

  it("coordonnées : jamais acceptées hors bornes", () => {
    const rng = new Rng(fuzzSeed());
    const check = {
      lat: ((coordinatesKeyword as unknown as { compile: (s: string) => (d: number) => boolean }).compile)("lat"),
      lon: ((coordinatesKeyword as unknown as { compile: (s: string) => (d: number) => boolean }).compile)("lon"),
    };
    const bound = { lat: 90, lon: 180 };
    for (let i = 0; i < RUNS; i++) {
      const n = rng.bool(0.3) ? rng.pick(NASTY_NUMBERS) * (rng.bool() ? 1 : -1) : (rng.next() - 0.5) * 400;
      for (const k of ["lat", "lon"] as const) {
        if (check[k](n)) assert(Math.abs(n) <= bound[k], `${k}=${n}`);
        assert.strictEqual(typeof getTzFromLon(n), "string");
      }
    }
  });
});
