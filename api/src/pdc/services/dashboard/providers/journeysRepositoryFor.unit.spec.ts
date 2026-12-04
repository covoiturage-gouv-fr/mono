import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { DatalakeJourneysRepository } from "./DatalakeJourneysRepository.ts";
import { journeysRepositoryFor } from "./journeysRepositoryFor.ts";
import { JourneysRepository } from "./JourneysRepository.ts";

describe("journeysRepositoryFor", () => {
  it("choisit le datalake si URL et clé sont renseignées", () => {
    assertEquals(journeysRepositoryFor({ url: "http://x", key: "k" }), DatalakeJourneysRepository);
  });

  it("garde la base API si l'URL ou la clé est vide ou absente", () => {
    assertEquals(journeysRepositoryFor({ url: "http://x", key: "" }), JourneysRepository);
    assertEquals(journeysRepositoryFor({ url: "", key: "k" }), JourneysRepository);
    assertEquals(journeysRepositoryFor({}), JourneysRepository);
  });
});
