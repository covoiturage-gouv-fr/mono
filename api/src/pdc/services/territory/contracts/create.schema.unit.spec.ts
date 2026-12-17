import { AjvValidator } from "#/pdc/providers/validator/AjvValidator.ts";
import { ValidatorExtension } from "#/pdc/providers/validator/ValidatorExtension.ts";
import assert from "node:assert/strict";
import { before, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { alias, create } from "./create.schema.ts";

describe("territory create schema", () => {
  let validator: AjvValidator;

  const body = (extra: Record<string, unknown> = {}) => ({
    company_id: 1,
    name: "Grand Lyon",
    selector: { com: ["69123"] },
    ...extra,
  });

  before(async () => {
    validator = new AjvValidator({ get: () => ({}) } as never);
    validator.boot();
    const ext = new ValidatorExtension([[alias, create]] as [string, unknown][]);
    await ext.init({ getContainer: () => ({ get: () => validator }) } as never);
  });

  it("accepte un nom de territoire courant", async () => {
    for (const name of ["Grand Lyon", "Métropole d'Aix-Marseille-Provence", "L’Isle & Vilaine, 35"]) {
      assert.deepStrictEqual(await validator.validate(body({ name }), alias), true);
    }
  });

  it("refuse un nom avec balise, vide, blanc ou trop long", async () => {
    for (const name of ["<b>x</b>", "<script>x</script>", "a > b", "", "   ", "a".repeat(257)]) {
      await assertRejects(() => validator.validate(body({ name }), alias));
    }
  });

  it("refuse un nom avec caractère de contrôle", async () => {
    for (const name of ["\u0000", "Nom\u0001", "Nom\r\nAutre", "Nom\u007f"]) {
      await assertRejects(() => validator.validate(body({ name }), alias));
    }
  });

  it("accepte accents, apostrophe, tiret interne, & et parenthèses", async () => {
    assert.deepStrictEqual(
      await validator.validate(body({ name: "Île-de-France Mobilités (IDFM) & l’Étoile d'or" }), alias),
      true,
    );
    assert.deepStrictEqual(await validator.validate(body({ name: "a".repeat(256) }), alias), true);
  });

  it("refuse un nom qui commence par un signe", async () => {
    for (const name of ["=Lyon", "+Lyon", "-Lyon", "@Lyon", "  =Lyon"]) {
      await assertRejects(() => validator.validate(body({ name }), alias));
    }
  });

  it("accepte le corps envoyé par le formulaire, sans contacts", async () => {
    assert.deepStrictEqual(await validator.validate(body({ siret: "12345678901234" }), alias), true);
  });

  it("valide les contacts quand ils sont fournis", async () => {
    const technical = { firstname: "Jean", email: "jean@example.com" };
    assert.deepStrictEqual(await validator.validate(body({ contacts: { technical } }), alias), true);
    await assertRejects(() => validator.validate(body({ contacts: { technical: { email: "pas-un-email" } } }), alias));
    await assertRejects(() => validator.validate(body({ contacts: { inconnu: technical } }), alias));
  });
});
