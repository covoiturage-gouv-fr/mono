import { assertEquals, assertRejects } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { InvalidParamsException } from "@/ilos/common/index.ts";
import { assertOperatorsExist, resolveDeclaredTerritory } from "./externalCampaignReferences.ts";

describe("externalCampaignReferences", () => {
  const rejected = async (run: () => Promise<unknown>) => {
    const error = await assertRejects(run, InvalidParamsException);
    return error.rpcError?.data;
  };

  it("déduit le libellé du référentiel, jamais du corps", async () => {
    const repository = { territoryLabel: (_t: string, _c: string) => Promise.resolve("CC Exemple") };
    assertEquals(await resolveDeclaredTerritory(repository, { territory_type: "epci", territory_code: "200000000" }), {
      territory_type: "epci",
      territory_code: "200000000",
      territory_label: "CC Exemple",
    });
  });

  it("refuse un code inconnu avec un message rattaché à territory_code", async () => {
    const repository = { territoryLabel: () => Promise.resolve(null) };
    assertEquals(
      await rejected(() => resolveDeclaredTerritory(repository, { territory_type: "com", territory_code: "99999" })),
      [
        "territory_code : Code inconnu dans le référentiel géographique pour le type com",
      ],
    );
    assertEquals(
      await rejected(() => resolveDeclaredTerritory(repository, { territory_type: "custom", territory_code: "4" })),
      [
        "territory_code : Territoire RPC inconnu",
      ],
    );
  });

  it("liste les opérateurs inconnus, et ne requête pas sans opérateur", async () => {
    await assertOperatorsExist({ unknownOperatorIds: () => Promise.resolve([]) }, [1, 2]);
    await assertOperatorsExist({ unknownOperatorIds: () => Promise.reject(new Error("pas d'appel")) }, []);
    assertEquals(
      await rejected(() => assertOperatorsExist({ unknownOperatorIds: () => Promise.resolve([7, 9]) }, [1, 7, 9])),
      [
        "operator_ids : Opérateurs inconnus : 7, 9",
      ],
    );
  });
});
