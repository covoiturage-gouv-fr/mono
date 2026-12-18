import assert from "node:assert/strict";
import { before, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { handler, kernel as kernelDecorator, serviceProvider } from "#/ilos/common/meta.ts";
import { Exception, InvalidParamsException } from "#/ilos/common/index.ts";
import { Boolean, DateOnly, Id, Month, Year } from "#/pdc/providers/superstruct/shared/index.ts";
import { Action as AbstractAction, ServiceProvider as AbstractServiceProvider } from "#/ilos/core/index.ts";
import { Kernel as AbstractKernel } from "#/ilos/framework/index.ts";
import { ValidatorMiddleware } from "#/pdc/providers/superstruct/ValidatorMiddleware.ts";
import * as superstruct from "superstruct";

describe("Validator Middleware v2", () => {
  const Test = superstruct.object({
    id: superstruct.number(),
    name: superstruct.string(),
  });

  class ActionA extends AbstractAction {
    static readonly ilos = handler({
      service: "test",
      method: "testA",
      middlewares: [["validate", Test]],
    });

    protected override async handle(): Promise<string> {
      return "ok";
    }
  }

  class ActionB extends AbstractAction {
    static readonly ilos = handler({
      service: "test",
      method: "testB",
      middlewares: [["validate", {}]],
    });

    protected override async handle(): Promise<string> {
      return "ok";
    }
  }

  class ServiceProvider extends AbstractServiceProvider {
    static readonly ilos = serviceProvider({
      middlewares: [[
        "validate",
        ValidatorMiddleware,
      ]],
      handlers: [
        ActionA,
        ActionB,
      ],
    });
  }

  class Kernel extends AbstractKernel {
    static override readonly ilos = kernelDecorator({
      children: [ServiceProvider],
    });
  }

  const kernel = new Kernel();
  before(async () => {
    await kernel.bootstrap();
  });

  it("should pass if everything ok", async () => {
    const response = await kernel.call("test:testA", { id: 1, name: "toto" }, { channel: { service: "test" } });
    assert(response, "ok");
  });

  it("should raise error if validation error", async () => {
    const err = await assertRejects<Exception>(
      async () => await kernel.call("test:testA", { id: 1, name: 1 }, { channel: { service: "test" } }),
      Exception,
    );
    assert.deepStrictEqual(err.rpcError?.data, [
      "name : Expected a string, but received: 1",
    ]);
  });

  it("should raise error if validation middleware is not properly configured", async () => {
    const err = await assertRejects<Exception>(
      async () => await kernel.call("test:testB", { id: 1, name: "toto" }, { channel: { service: "test" } }),
      Exception,
    );
    assert.deepStrictEqual(err.rpcError?.data, "Validator has not been properly configured : {}");
  });

  describe("entrée client qui fait échouer un coercer ou l'affichage d'une valeur", () => {
    const middleware = new ValidatorMiddleware();
    const next = (params: unknown) => Promise.resolve(params);
    const Params = superstruct.object({
      id: superstruct.optional(Id),
      date: superstruct.optional(DateOnly),
      flag: superstruct.optional(Boolean),
      year: superstruct.optional(Year),
      month: superstruct.optional(Month),
      name: superstruct.optional(superstruct.string()),
    });
    const cases: Record<string, unknown> = {
      "nombre illisible": { id: "abc" },
      "nombre suivi de lettres": { id: "12abc" },
      "notation exponentielle": { id: "1e3" },
      "nombre décimal": { id: "1.5" },
      "nombre hexadécimal": { id: "0x10" },
      "espace autour du nombre": { id: " 12" },
      "année suivie de lettres": { year: "2024abc" },
      "mois suivi de lettres": { month: "12abc" },
      "nombre négatif": { id: "-1" },
      "date hors calendrier": { date: "2024-13-45" },
      "29 février d'une année non bissextile": { date: "2023-02-29" },
      "date sans zéro initial": { date: "2024-1-01" },
      "date et heure": { date: "2024-01-01T00:00:00Z" },
      "booléen inconnu": { flag: "maybe" },
      "second champ invalide après le premier": { name: 1, id: "abc" },
      "toString qui n'est pas une fonction": { name: JSON.parse('{"toString":{}}') },
    };
    for (const [label, params] of Object.entries(cases)) {
      it(label, async () => {
        await assertRejects(
          () => middleware.process(params as never, {} as never, next as never, Params as never),
          InvalidParamsException,
        );
      });
    }

    it("le champ fautif est nommé quand un coercer refuse la valeur", async () => {
      for (const [field, value] of [["id", "abc"], ["id", "-1"], ["date", "2024-13-45"], ["flag", "maybe"]]) {
        const err = await assertRejects<Exception>(
          () => middleware.process({ [field]: value } as never, {} as never, next as never, Params as never),
          InvalidParamsException,
        );
        const data = err.rpcError?.data as string[];
        assert(data[0].startsWith(`${field} : `), `${field}=${value} : ${data}`);
      }
    });

    it("le message ne renvoie pas une valeur reçue démesurée", async () => {
      const err = await assertRejects<Exception>(
        () =>
          middleware.process(
            { name: "x".repeat(10_000), id: "y".repeat(10_000) } as never,
            {} as never,
            next as never,
            Params as never,
          ),
        InvalidParamsException,
      );
      for (const message of err.rpcError?.data as string[]) {
        assert(message.length <= 300, `${message.length} caractères`);
      }
    });

    it("date AAAA-MM-JJ valide lue à minuit UTC", async () => {
      for (const date of ["2024-02-29", "2026-12-31"]) {
        const out = await middleware.process({ date } as never, {} as never, next as never, Params as never);
        assert.deepStrictEqual(out, { date: new Date(`${date}T00:00:00Z`) });
      }
    });

    it("valeurs valides inchangées", async () => {
      const out = await middleware.process(
        { id: "12", flag: "true", year: "2024", month: "12" } as never,
        {} as never,
        next as never,
        Params as never,
      );
      assert.deepStrictEqual(out, { id: 12, flag: true, year: 2024, month: 12 });
    });
  });
});
