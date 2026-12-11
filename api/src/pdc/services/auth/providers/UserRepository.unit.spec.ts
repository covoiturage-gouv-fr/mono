import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { UserRepository } from "./UserRepository.ts";

type Query = { text: string; values: unknown[] };

describe("UserRepository.authenticateByEmail", () => {
  const queries: Query[] = [];
  const connection = {
    query: (q: Query) => {
      queries.push(q);
      if (q.text.includes("SELECT")) {
        return Promise.resolve([{ _id: 42, email: "jean@example.com", role: "territory.user", analytics_id: "x" }]);
      }
      return Promise.resolve([]);
    },
  };
  const scopeRepository = { findByUser: async () => [], findDefault: async () => null };
  // deno-lint-ignore no-explicit-any
  const repository = new UserRepository(connection as any, scopeRepository as any);

  it("met à jour la dernière connexion du compte lu, quelle que soit la casse de l'e-mail reçu", async () => {
    await repository.authenticateByEmail("Jean@Example.COM");

    const update = queries.find((q) => q.text.includes("UPDATE"))!;
    assertEquals(update.text.includes("WHERE _id ="), true);
    assertEquals(update.values.includes(42), true);
    assertEquals(update.values.includes("Jean@Example.COM"), false);
  });
});
