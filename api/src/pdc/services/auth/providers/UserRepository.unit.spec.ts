import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PersonalDataProvider } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { proconnectLinkState, UserRepository } from "./UserRepository.ts";

type Query = { text: string; values: unknown[] };

describe("UserRepository.authenticateByEmail", () => {
  const queries: Query[] = [];
  const connection = {
    getClient: () => ({
      query: (q: Query) => {
        queries.push(q);
        if (q.text.includes("SELECT")) {
          return Promise.resolve({
            rows: [{
              _id: 42,
              pd_key_version: 1,
              pd_email: "jean@example.com",
              role: "territory.user",
              analytics_id: "x",
            }],
          });
        }
        return Promise.resolve({ rows: [] });
      },
    }),
  };
  const scopeRepository = { findByUser: async () => [], findDefault: async () => null };
  // deno-lint-ignore no-explicit-any
  const repository = new UserRepository(connection as any, scopeRepository as any, new PersonalDataProvider());

  it("met à jour la dernière connexion du compte lu, quelle que soit la casse de l'e-mail reçu", async () => {
    await repository.authenticateByEmail("Jean@Example.COM");

    const update = queries.find((q) => q.text.includes("UPDATE"))!;
    assert.deepStrictEqual(update.text.includes("WHERE _id ="), true);
    assert.deepStrictEqual(update.values.includes(42), true);
    assert.deepStrictEqual(update.values.includes("Jean@Example.COM"), false);
  });
});

describe("proconnectLinkState", () => {
  it("unlinked quand le compte n'a pas encore de sub", () => {
    assert.deepStrictEqual(proconnectLinkState(1, "s", [{ _id: 1, proconnect_sub: null }]), "unlinked");
  });

  it("match quand le sub enregistré est identique", () => {
    assert.deepStrictEqual(proconnectLinkState(1, "s", [{ _id: 1, proconnect_sub: "s" }]), "match");
  });

  it("mismatch quand le sub enregistré diffère", () => {
    assert.deepStrictEqual(proconnectLinkState(1, "s", [{ _id: 1, proconnect_sub: "autre" }]), "mismatch");
  });

  it("taken quand le sub est lié à un autre compte", () => {
    const rows = [{ _id: 1, proconnect_sub: null }, { _id: 2, proconnect_sub: "s" }];
    assert.deepStrictEqual(proconnectLinkState(1, "s", rows), "taken");
  });

  it("mismatch quand le compte a disparu", () => {
    assert.deepStrictEqual(proconnectLinkState(1, "s", []), "mismatch");
  });

  it("mismatch quand le sub est vide", () => {
    assert.deepStrictEqual(proconnectLinkState(1, "", [{ _id: 1, proconnect_sub: null }]), "mismatch");
  });
});
