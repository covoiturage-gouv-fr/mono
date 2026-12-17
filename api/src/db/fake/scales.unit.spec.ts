import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { policies } from "#/pdc/services/policy/engine/policies/index.ts";
import { OperatorsEnum } from "#/pdc/services/policy/interfaces/engine/OperatorsEnum.ts";
import { generateCarpools } from "../synthetic/carpools.ts";
import { profileErrors } from "../synthetic/profile.ts";
import { isValidSiret } from "../synthetic/siret.ts";
import { buildFakeProfile, FAKE_EMAIL_DOMAIN, FAKE_SIREN_PREFIX, fakeSiret, SCALE_NAMES, SCALES } from "./scales.ts";

const DATE = "2026-12-01";
const HUMAN_ROLES = [
  "registry.admin",
  "registry.user",
  "operator.admin",
  "operator.user",
  "territory.admin",
  "territory.user",
  "territory.demo",
];

describe("fake / scales", () => {
  it("builds the same profile for the same seed", () => {
    for (const scale of SCALE_NAMES) {
      assert.deepStrictEqual(buildFakeProfile("42", scale, DATE), buildFakeProfile("42", scale, DATE));
    }
  });

  it("builds another dataset for another seed", () => {
    const a = buildFakeProfile("42", "small", DATE);
    const b = buildFakeProfile("43", "small", DATE);
    assert.notDeepStrictEqual(a.seed, b.seed);
    const communes = {
      plateau: [{ arr: "91471", lon: 2.18, lat: 48.69, pop: 1 }, { arr: "91477", lon: 2.24, lat: 48.71, pop: 1 }],
    };
    const only = (p: typeof a) => ({ ...p, territories: p.territories.slice(0, 1) });
    const ref = new Date(`${DATE}T00:00:00Z`);
    assert.notDeepStrictEqual(
      generateCarpools(only(a), ref, communes).map((c) => c.uuid),
      generateCarpools(only(b), ref, communes).map((c) => c.uuid),
    );
  });

  it("builds coherent profiles at every scale", () => {
    for (const scale of SCALE_NAMES) {
      for (const seed of ["1", "42", "pentest"]) {
        const profile = buildFakeProfile(seed, scale, DATE);
        assert.deepStrictEqual(profileErrors(profile), [], `${scale}/${seed}`);
        assert.deepStrictEqual(profile.operators.length, SCALES[scale].operators);
        assert.deepStrictEqual(profile.territories.length, SCALES[scale].territories);
        assert.deepStrictEqual(profile.months, SCALES[scale].months);
      }
    }
  });

  it("grows with the scale", () => {
    const volume = (s: (typeof SCALE_NAMES)[number]) =>
      SCALES[s].territories * SCALES[s].months * SCALES[s].perTerritoryPerMonth;
    assert(volume("small") < volume("medium"));
    assert(volume("medium") < volume("large"));
  });

  it("has a user of every human role, scoped to an existing entity", () => {
    const profile = buildFakeProfile("1", "small", DATE);
    assert.deepStrictEqual([...new Set(profile.users.map((u) => u.role))].sort(), [...HUMAN_ROLES].sort());
    const emails = new Set(profile.users.map((u) => u.email));
    const territories = new Set(profile.territories.map((t) => t.key));
    for (const scope of profile.extraScopes) {
      assert(emails.has(scope.email), scope.email);
      assert(territories.has(scope.territory), scope.territory);
    }
  });

  it("only uses fictitious identifiers", () => {
    const profile = buildFakeProfile("1", "large", DATE);
    for (const { siret } of [...profile.operators, ...profile.territories]) {
      assert(isValidSiret(siret), siret);
      assert(siret.startsWith(FAKE_SIREN_PREFIX), siret);
    }
    for (const user of profile.users) {
      assert(user.email.endsWith(`@${FAKE_EMAIL_DOMAIN}`), user.email);
    }
    const realNames = Object.keys(OperatorsEnum).map((k) => k.replaceAll("_", " ").toLowerCase());
    for (const { name, legal_name } of [...profile.operators, ...profile.territories]) {
      assert(/fictif|fictive/i.test(name) && /fictif|fictive/i.test(legal_name), name);
      assert(!realNames.some((real) => name.toLowerCase().includes(real)), name);
    }
  });

  it("only uses known campaign handlers", () => {
    for (const territory of buildFakeProfile("1", "large", DATE).territories) {
      for (const campaign of territory.campaigns) assert(policies.has(campaign.handler), campaign.handler);
    }
  });

  it("builds valid and distinct SIRET", () => {
    const sirets = Array.from({ length: 100 }, (_, i) => fakeSiret(i));
    assert.deepStrictEqual(new Set(sirets).size, 100);
    assert(sirets.every(isValidSiret));
    assertThrows(() => fakeSiret(100), Error, "hors plage");
    assertThrows(() => fakeSiret(-1), Error, "hors plage");
  });
});
