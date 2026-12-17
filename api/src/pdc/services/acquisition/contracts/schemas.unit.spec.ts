import { AjvValidator } from "#/pdc/providers/validator/AjvValidator.ts";
import { ValidatorExtension } from "#/pdc/providers/validator/ValidatorExtension.ts";
import assert from "node:assert/strict";
import { before, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { isAtLeastV3_5 } from "./apiVersion.ts";
import { alias as cancelAlias, binding as cancelBinding, bindingV3_5 as cancelBindingV3_5 } from "./cancel.schema.ts";
import { alias as listAlias, binding as listBinding, bindingV3_5 as listBindingV3_5 } from "./list.schema.ts";
import { alias as patchAlias, binding as patchBinding, bindingV3_5 as patchBindingV3_5 } from "./patch.schema.ts";
import { alias as statusAlias, binding as statusBinding, bindingV3_5 as statusBindingV3_5 } from "./status.schema.ts";

const patchV3_5 = patchBindingV3_5[0] as string;
const cancelV3_5 = cancelBindingV3_5[0] as string;
const statusV3_5 = statusBindingV3_5[0] as string;
const listV3_5 = listBindingV3_5[0] as string;

const patchBody = () => ({
  operator_journey_id: "j1",
  operator_class: "C",
  incentives: [],
  start: { datetime: "2024-01-01T09:00:00Z", lat: 48.8, lon: 2.3 },
  end: { datetime: "2024-01-01T10:00:00+01:00", lat: 48.9, lon: 2.4 },
  distance: 10000,
});

describe("acquisition schemas", () => {
  let validator: AjvValidator;

  before(async () => {
    validator = new AjvValidator({ get: () => ({}) } as never);
    validator.boot();
    const ext = new ValidatorExtension(
      [
        patchBinding,
        patchBindingV3_5,
        cancelBinding,
        cancelBindingV3_5,
        statusBinding,
        statusBindingV3_5,
        listBinding,
        listBindingV3_5,
      ] as [
        string,
        unknown,
      ][],
    );
    await ext.init({ getContainer: () => ({ get: () => validator }) } as never);
  });

  describe("PATCH", () => {
    it("v3.5 accepts a valid body", async () => {
      assert.deepStrictEqual(await validator.validate(patchBody(), patchV3_5), true);
    });
    it("v3.5 refuses operator_id, v3.4 still accepts it", async () => {
      assert.deepStrictEqual(await validator.validate({ ...patchBody(), operator_id: 2 }, patchAlias), true);
      await assertRejects(() => validator.validate({ ...patchBody(), operator_id: 2 }, patchV3_5));
    });
    for (const id of ["-ab", "a/b", "é", "<script>"]) {
      it(`v3.5 refuses operator_journey_id ${id}, v3.4 accepts it`, async () => {
        assert.deepStrictEqual(await validator.validate({ ...patchBody(), operator_journey_id: id }, patchAlias), true);
        await assertRejects(() => validator.validate({ ...patchBody(), operator_journey_id: id }, patchV3_5));
      });
    }
    it("v3.5 refuses a date with a space separator, v3.4 accepts it", async () => {
      const body = () => ({ ...patchBody(), start: { ...patchBody().start, datetime: "2024-01-01 09:00:00Z" } });
      assert.deepStrictEqual(await validator.validate(body(), patchAlias), true);
      await assertRejects(() => validator.validate(body(), patchV3_5));
    });
    it("NUL in operator_trip_id: refused in v3.4 and v3.5", async () => {
      const body = () => ({ ...patchBody(), operator_trip_id: "a\u0000b" });
      await assertRejects(() => validator.validate(body(), patchAlias));
      await assertRejects(() => validator.validate(body(), patchV3_5));
    });
    it("incentive with a fractional amount or duplicate index: refused in v3.4 and v3.5", async () => {
      const fractional = () => ({ ...patchBody(), incentives: [{ index: 0, siret: "13002526500013", amount: 1.5 }] });
      const i = { index: 0, siret: "13002526500013", amount: 1 };
      const duplicate = () => ({ ...patchBody(), incentives: [i, { ...i }] });
      for (const alias of [patchAlias, patchV3_5]) {
        await assertRejects(() => validator.validate(fractional(), alias));
        await assertRejects(() => validator.validate(duplicate(), alias));
      }
    });
  });

  describe("cancel and status", () => {
    it("v3.5 refuses an operator_journey_id outside the identifier pattern, v3.4 accepts it", async () => {
      for (const id of ["a/b", "a\\b", "-ab", "a b", "é1"]) {
        assert.deepStrictEqual(await validator.validate({ operator_journey_id: id, code: "x" }, cancelAlias), true);
        await assertRejects(() => validator.validate({ operator_journey_id: id, code: "x" }, cancelV3_5));
        assert.deepStrictEqual(await validator.validate({ operator_journey_id: id }, statusAlias), true);
        await assertRejects(() => validator.validate({ operator_journey_id: id }, statusV3_5));
      }
    });
    it("v3.5 accepts a valid operator_journey_id", async () => {
      assert.deepStrictEqual(await validator.validate({ operator_journey_id: "abc123", code: "x" }, cancelV3_5), true);
      assert.deepStrictEqual(await validator.validate({ operator_journey_id: "abc123" }, statusV3_5), true);
      for (const id of ["cb82956e-3a43-4925-9891-47d9b2ba0186", "ABC_def-12", "a".repeat(256)]) {
        assert.deepStrictEqual(await validator.validate({ operator_journey_id: id }, statusV3_5), true, id);
      }
    });
  });

  describe("list", () => {
    it("refuses a negative limit or offset (400 instead of a database error)", async () => {
      await assertRejects(() => validator.validate({ status: "ok", limit: -1 }, listAlias));
      await assertRejects(() => validator.validate({ status: "ok", offset: -1 }, listAlias));
    });
    it("keeps accepting limit above 100 before v3.5", async () => {
      assert.deepStrictEqual(await validator.validate({ status: "ok", limit: 500, offset: 0 }, listAlias), true);
    });
    it("v3.5 caps limit at 100", async () => {
      assert.deepStrictEqual(await validator.validate({ status: "ok", limit: 100, offset: 0 }, listV3_5), true);
      await assertRejects(() => validator.validate({ status: "ok", limit: 101 }, listV3_5));
    });
    it("caps offset at 10000 on every version", async () => {
      assert.deepStrictEqual(await validator.validate({ status: "ok", offset: 10000 }, listAlias), true);
      await assertRejects(() => validator.validate({ status: "ok", offset: 10001 }, listAlias));
      await assertRejects(() => validator.validate({ status: "ok", offset: 10001 }, listV3_5));
    });
    it("v3.5 still refuses a negative limit or offset", async () => {
      await assertRejects(() => validator.validate({ status: "ok", limit: -1 }, listV3_5));
      await assertRejects(() => validator.validate({ status: "ok", offset: -1 }, listV3_5));
    });
  });

  describe("isAtLeastV3_5", () => {
    it("v3.5 and later are concerned, broad ranges are not", () => {
      assert.deepStrictEqual(isAtLeastV3_5(">=3.5.0 <3.6.0"), true);
      assert.deepStrictEqual(isAtLeastV3_5(">=3.6.0 <3.7.0"), true);
      assert.deepStrictEqual(isAtLeastV3_5(">=3.4.0 <3.5.0"), false);
      assert.deepStrictEqual(isAtLeastV3_5(">=3.0.0 <4.0.0"), false);
      assert.deepStrictEqual(isAtLeastV3_5(undefined), false);
    });
  });
});

describe("acquisition schemas, identifiants du chemin", () => {
  it("NUL dans le chemin : refusé dès la v3", async () => {
    const validator = new AjvValidator({ get: () => ({}) } as never);
    validator.boot();
    await new ValidatorExtension([cancelBinding, statusBinding] as [string, unknown][]).init(
      { getContainer: () => ({ get: () => validator }) } as never,
    );
    await assertRejects(() => validator.validate({ operator_journey_id: "a\u0000b" }, statusAlias));
    await assertRejects(() => validator.validate({ operator_journey_id: "a\u0000b", code: "x" }, cancelAlias));
  });
});
