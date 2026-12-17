import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { type ContextType, ForbiddenException } from "#/ilos/common/index.ts";
import { ExportParams } from "../models/ExportParams.ts";
import { listAction, requireUserId } from "./ListAction.ts";

const ctx = (user: Record<string, unknown>): ContextType => ({
  call: { user },
  channel: { service: "proxy" },
});

describe("export: propriétaire obligatoire", () => {
  it("renvoie l'identifiant d'une session utilisateur", () => {
    assert.deepStrictEqual(requireUserId(ctx({ _id: 42, role: "territory.admin" })), 42);
  });

  // Jeton Bearer (credentials opérateur) : rôle et opérateur, mais pas d'identifiant utilisateur.
  // Sans garde, le filtre `created_by` disparaît et la liste renvoie tous les exports.
  it("refuse une session sans identifiant utilisateur", () => {
    assertThrows(
      () => requireUserId(ctx({ operator_id: 3, role: "operator.application" })),
      ForbiddenException,
    );
  });

  it("refuse un identifiant qui n'est pas un nombre", () => {
    assertThrows(() => requireUserId(ctx({ _id: "42" })), ForbiddenException);
    assertThrows(() => requireUserId(ctx({ _id: null })), ForbiddenException);
  });

  it("refuse un contexte sans utilisateur", () => {
    assertThrows(() => requireUserId({} as ContextType), ForbiddenException);
  });
});

describe("export: liste", () => {
  const exp = (uuid: string, geo_selector: Record<string, string[]>) => ({
    uuid,
    params: new ExportParams({ start_at: new Date("2026-01-01"), end_at: new Date("2026-02-01"), geo_selector }),
    filename: null,
    file_size: null,
    status: "success",
  });

  it("résout une seule fois les noms d'un même périmètre", async () => {
    const lookups: unknown[] = [];
    const repository = {
      list: () =>
        Promise.resolve([
          exp("a", { aom: ["217500016"] }),
          exp("b", { aom: ["217500016"] }),
          exp("c", { com: ["75056"] }),
        ]),
    };
    const territoryService = {
      getTerritoryNames: (selector: unknown) => {
        lookups.push(selector);
        return Promise.resolve([JSON.stringify(selector)]);
      },
    };
    // deno-lint-ignore no-explicit-any
    const action = new listAction(repository as any, territoryService as any);
    // deno-lint-ignore no-explicit-any
    const { data } = await (action as any).handle({}, ctx({ _id: 42 }));

    assert.deepStrictEqual(lookups.length, 2);
    assert.deepStrictEqual(data.map((d: { geo_selector: string[] }) => d.geo_selector), [
      ['{"aom":["217500016"]}'],
      ['{"aom":["217500016"]}'],
      ['{"com":["75056"]}'],
    ]);
  });
});
