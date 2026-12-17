import type { ContextType } from "#/ilos/common/index.ts";
import { AjvValidator } from "#/pdc/providers/validator/AjvValidator.ts";
import { ValidatorExtension } from "#/pdc/providers/validator/ValidatorExtension.ts";
import assert from "node:assert/strict";
import { before, describe, it } from "node:test";
import { assertRejects, assertThrows } from "#/lib/test/assert.ts";
import { v3_5alias, v3_5binding, v3alias, v3binding } from "../contracts/create.schema.ts";
import { CreateJourneyAction } from "./CreateJourneyAction.ts";

const identity = { identity_key: "a".repeat(64), operator_user_id: "u1", phone_trunc: "+336010203" };
const base = {
  operator_journey_id: "j1",
  operator_trip_id: "t1",
  operator_class: "C",
  incentives: [],
  start: { datetime: "2024-01-01T09:00:00+01:00", lat: 48.8, lon: 2.3 },
  end: { datetime: "2024-01-01T10:00:00+01:00", lat: 48.9, lon: 2.4 },
  distance: 10000,
  driver: { identity, revenue: 1 },
  passenger: { identity, contribution: 1, seats: 2 },
};
const pristine = structuredClone(base);
const legacyIdentity = {
  ...identity,
  phone: "+33601020304",
  over_18: true,
  travel_pass: { name: "navigo", user_id: "x" },
};
const legacy = {
  ...base,
  licence_plate: "AB-123-CD",
  driver: { identity: legacyIdentity, revenue: 1 },
  passenger: { identity: legacyIdentity, contribution: 1 },
};

const removedIdentityFields: Record<string, unknown> = {
  firstname: "x",
  lastname: "x",
  email: "a@b.fr",
  company: "x",
  travel_pass: { name: "navigo", user_id: "x" },
  phone: "+33601020304",
  over_18: true,
};

describe("CreateJourneyAction schemas", () => {
  let validator: AjvValidator;

  before(async () => {
    validator = new AjvValidator({ get: () => ({}) } as never);
    validator.boot();
    const ext = new ValidatorExtension([v3binding, v3_5binding] as [string, unknown][]);
    await ext.init({ getContainer: () => ({ get: () => validator }) } as never);
  });

  it("v3.3/v3.4 schema still accepts legacy fields", async () => {
    assert.deepStrictEqual(await validator.validate(structuredClone(legacy), v3alias), true);
  });

  it("v3.5 accepts the minimal payload", async () => {
    assert.deepStrictEqual(await validator.validate(structuredClone(base), v3_5alias), true);
  });

  // operator_id est injecté par le middleware de groupe avant la validation.
  it("v3.5 accepts the operator_id injected from the context", async () => {
    assert.deepStrictEqual(await validator.validate({ ...structuredClone(base), operator_id: 1 }, v3_5alias), true);
  });

  const removed: [string, object][] = [
    ["licence_plate", { ...base, licence_plate: "AB-123-CD" }],
    ["incentive_counterparts", { ...base, incentive_counterparts: [] }],
    ["passenger.payments", { ...base, passenger: { ...base.passenger, payments: [] } }],
  ];
  for (const [field, value] of Object.entries(removedIdentityFields)) {
    for (const who of ["driver", "passenger"] as const) {
      removed.push([
        `${who}.identity.${field}`,
        { ...base, [who]: { ...base[who], identity: { ...identity, [field]: value } } },
      ]);
    }
  }
  for (const [name, payload] of removed) {
    it(`v3.5 rejects ${name}`, async () => {
      await assertRejects(() => validator.validate(payload, v3_5alias));
    });
  }

  for (const who of ["driver", "passenger"] as const) {
    it(`v3.5 requires ${who}.identity.phone_trunc`, async () => {
      const { phone_trunc: _, ...noTrunc } = identity;
      const payload = { ...base, [who]: { ...base[who], identity: noTrunc } };
      await assertRejects(() => validator.validate(payload, v3_5alias));
    });
  }

  describe("durcissement v3.5", () => {
    // Les tests précédents mutent `base` (cast des dates) : repartir d'une copie intacte.
    const fresh = () => structuredClone(pristine) as typeof base;
    const withId = (field: string, value: unknown) => {
      const p = fresh();
      if (field === "operator_user_id") (p.driver.identity as Record<string, unknown>).operator_user_id = value;
      else (p as Record<string, unknown>)[field] = value;
      return p;
    };
    const withIdentityKey = (value: unknown) => {
      const p = fresh();
      (p.driver.identity as Record<string, unknown>).identity_key = value;
      return p;
    };
    const withDate = (value: string) => {
      const p = fresh();
      p.start.datetime = value;
      return p;
    };

    const badJourneyIds = ["-ab", "é", "a/b", "a\\b", "=1+1", "<script>x</script>", "a b", "😀", "", "a".repeat(257)];
    for (const id of badJourneyIds) {
      it(`v3.5 rejects operator_journey_id ${JSON.stringify(id.slice(0, 20))}`, async () => {
        await assertRejects(() => validator.validate(withId("operator_journey_id", id), v3_5alias));
      });
    }
    it("v3.4 keeps accepting free-form operator_journey_id, without rewriting in v3.5", async () => {
      assert.deepStrictEqual(await validator.validate(withId("operator_journey_id", "ABC/é"), v3alias), true);
    });
    for (const field of ["operator_journey_id", "operator_trip_id", "operator_user_id"]) {
      it(`v3.5 accepts a UUID or a base64url ${field}`, async () => {
        for (const id of ["cb82956e-3a43-4925-9891-47d9b2ba0186", "Ab_9-xY", "0"]) {
          assert.deepStrictEqual(await validator.validate(withId(field, id), v3_5alias), true, id);
        }
        await assertRejects(() => validator.validate(withId(field, "-1+2"), v3_5alias));
      });
    }
    it("v3.5 accepts a 256 character operator_journey_id", async () => {
      assert.deepStrictEqual(await validator.validate(withId("operator_journey_id", "a".repeat(256)), v3_5alias), true);
    });

    for (const field of ["operator_journey_id", "operator_trip_id", "operator_user_id"]) {
      for (const [name, bad] of [["NUL", "a\u0000b"], ["lone surrogate", "a\ud800b"]]) {
        it(`${field} with ${name}: 400 in v3.4 and v3.5`, async () => {
          await assertRejects(() => validator.validate(withId(field, bad), v3alias));
          await assertRejects(() => validator.validate(withId(field, bad), v3_5alias));
        });
      }
    }
    for (const field of ["operator_trip_id", "operator_user_id"]) {
      it(`v3.5 rejects control characters in ${field}`, async () => {
        await assertRejects(() => validator.validate(withId(field, "a\nb"), v3_5alias));
        await assertRejects(() => validator.validate(withId(field, "a\u007fb"), v3_5alias));
      });
      it(`v3.4 still accepts a newline in ${field}`, async () => {
        assert.deepStrictEqual(await validator.validate(withId(field, "a\nb"), v3alias), true);
      });
      it(`v3.5 refuses a free-form ${field}, v3.4 keeps it`, async () => {
        await assertRejects(() => validator.validate(withId(field, "Jean Dupont é@x.fr"), v3_5alias));
        assert.deepStrictEqual(await validator.validate(withId(field, "Jean Dupont é@x.fr"), v3alias), true);
      });
    }

    it("incentives amount must be an integer (v3.4 and v3.5)", async () => {
      const p = { ...fresh(), incentives: [{ index: 0, siret: "13002526500013", amount: 1.5 }] };
      await assertRejects(() => validator.validate(structuredClone(p), v3alias));
      await assertRejects(() => validator.validate(structuredClone(p), v3_5alias));
      p.incentives[0].amount = 2;
      assert.deepStrictEqual(await validator.validate(structuredClone(p), v3_5alias), true);
    });
    it("incentives indexes must be unique (v3.4 and v3.5)", async () => {
      const i = { index: 0, siret: "13002526500013", amount: 1 };
      const p = { ...fresh(), incentives: [i, { ...i, amount: 2 }] };
      await assertRejects(() => validator.validate(structuredClone(p), v3alias));
      await assertRejects(() => validator.validate(structuredClone(p), v3_5alias));
      p.incentives[1].index = 1;
      assert.deepStrictEqual(await validator.validate(structuredClone(p), v3_5alias), true);
    });

    it("identity_key: [] gives 400 in v3.4 and v3.5", async () => {
      await assertRejects(() => validator.validate(withIdentityKey([]), v3alias));
      await assertRejects(() => validator.validate(withIdentityKey([]), v3_5alias));
    });
    for (const value of [null, 0, true, {}]) {
      it(`identity_key ${JSON.stringify(value)}: accepted in v3.4, refused in v3.5`, async () => {
        assert.deepStrictEqual(await validator.validate(withIdentityKey(value), v3alias), true);
        await assertRejects(() => validator.validate(withIdentityKey(value), v3_5alias));
      });
    }

    it("v3.5 refuses a full-width plus in phone_trunc, v3.4 still accepts it", async () => {
      const p = () => {
        const payload = fresh();
        payload.driver.identity.phone_trunc = "\uff0b336010203";
        return payload;
      };
      assert.deepStrictEqual(await validator.validate(p(), v3alias), true);
      await assertRejects(() => validator.validate(p(), v3_5alias));
    });

    for (const value of ["2024-01-01 09:00:00Z", "2024-01-01 09:00:00+01:00"]) {
      it(`date ${JSON.stringify(value)}: accepted in v3.4, refused in v3.5`, async () => {
        assert.deepStrictEqual(await validator.validate(withDate(value), v3alias), true);
        await assertRejects(() => validator.validate(withDate(value), v3_5alias));
      });
    }
    for (const value of ["2024-01-01T09:00:00Z", "2024-01-01T09:00:00.123Z", "2024-01-01T09:00:00+01:00"]) {
      it(`v3.5 accepts date ${value}`, async () => {
        assert.deepStrictEqual(await validator.validate(withDate(value), v3_5alias), true);
      });
    }

    it("v3.5 accepts the example of the spec", async () => {
      const example = {
        operator_journey_id: "cb82956e343492591",
        operator_trip_id: "b4d5c6e7-1234-4abc-9def-0123456789ab",
        operator_class: "B",
        incentives: [{ index: 0, siret: "13002526500013", amount: 100 }],
        start: { datetime: "2026-12-07T08:00:00Z", lat: 48.8566, lon: 2.3522 },
        end: { datetime: "2026-12-07T08:30:00.000+01:00", lat: 48.9, lon: 2.4 },
        distance: 12000,
        driver: { identity: { ...identity, operator_user_id: "d2e8a6c4-9e3a-4b6f" }, revenue: 5 },
        passenger: { identity: { ...identity }, contribution: 2, seats: 1 },
      };
      assert.deepStrictEqual(await validator.validate(example, v3_5alias), true);
    });
  });

  describe("schema selection", () => {
    class TestAction extends CreateJourneyAction {
      alias(range?: string) {
        return this.schemaAlias({ call: { api_version_range: range } } as ContextType);
      }
    }
    const action = new TestAction(undefined as never, undefined as never);

    it("/v3.5 and /v3.6 use the v3.5 schema", () => {
      assert.deepStrictEqual(action.alias(">=3.6.0 <3.7.0"), v3_5alias);
      assert.deepStrictEqual(action.alias(">=3.5.0 <3.6.0"), v3_5alias);
      assert.deepStrictEqual(action.alias("3.5.0"), v3_5alias);
      assert.deepStrictEqual(action.alias(">=3.4.0 <3.5.0"), v3alias);
      assert.deepStrictEqual(action.alias(">=3.3.0 <3.4.0"), v3alias);
      assert.deepStrictEqual(action.alias(">=3.0.0 <4.0.0"), v3alias);
      assert.deepStrictEqual(action.alias(undefined), v3alias);
    });
  });
});

describe("CreateJourneyAction refus 422", () => {
  // deno-lint-ignore no-explicit-any
  const action = new CreateJourneyAction(null as any, null as any) as any;
  const result = (labels: string[]) => ({
    terms_violation_error_labels: labels,
    terms_violation_error_details: labels.map((label) => ({ label })),
  });

  it("départ trop ancien : type journey-expired, motifs conservés", () => {
    const e = assertThrows(() => action.validateResults({}, result(["expired"])));
    assert.deepStrictEqual((e as unknown as { problem: { type: string } }).problem.type, "journey-expired");
    assert.deepStrictEqual(
      (e as unknown as { rpcError: { data: { terms_violation_labels: string[] } } }).rpcError.data.terms_violation_labels,
      [
        "expired",
      ],
    );
  });

  it("autre motif : pas de type dédié (terms-violation par défaut)", () => {
    const e = assertThrows(() => action.validateResults({}, result(["distance_too_short"])));
    assert.deepStrictEqual((e as unknown as { problem?: unknown }).problem, undefined);
  });
});
