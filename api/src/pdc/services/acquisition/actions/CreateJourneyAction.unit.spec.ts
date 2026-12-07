import { ContextType } from "@/ilos/common/index.ts";
import { AjvValidator } from "@/pdc/providers/validator/AjvValidator.ts";
import { ValidatorExtension } from "@/pdc/providers/validator/ValidatorExtension.ts";
import { assertEquals, assertRejects } from "dep:assert";
import { beforeAll, describe, it } from "dep:testing-bdd";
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

  beforeAll(async () => {
    validator = new AjvValidator({ get: () => ({}) } as never);
    validator.boot();
    const ext = new ValidatorExtension([v3binding, v3_5binding] as [string, unknown][]);
    await ext.init({ getContainer: () => ({ get: () => validator }) } as never);
  });

  it("v3.3/v3.4 schema still accepts legacy fields", async () => {
    assertEquals(await validator.validate(structuredClone(legacy), v3alias), true);
  });

  it("v3.5 accepts the minimal payload", async () => {
    assertEquals(await validator.validate(structuredClone(base), v3_5alias), true);
  });

  // operator_id est injecté par le middleware de groupe avant la validation.
  it("v3.5 accepts the operator_id injected from the context", async () => {
    assertEquals(await validator.validate({ ...structuredClone(base), operator_id: 1 }, v3_5alias), true);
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

  describe("schema selection", () => {
    class TestAction extends CreateJourneyAction {
      alias(range?: string) {
        return this.schemaAlias({ call: { api_version_range: range } } as ContextType);
      }
    }
    const action = new TestAction(undefined as never, undefined as never);

    it("only /v3.5 uses the v3.5 schema", () => {
      assertEquals(action.alias(">=3.5.0 <3.6.0"), v3_5alias);
      assertEquals(action.alias("3.5.0"), v3_5alias);
      assertEquals(action.alias(">=3.4.0 <3.5.0"), v3alias);
      assertEquals(action.alias(">=3.3.0 <3.4.0"), v3alias);
      assertEquals(action.alias(">=3.0.0 <4.0.0"), v3alias);
      assertEquals(action.alias(undefined), v3alias);
    });
  });
});
