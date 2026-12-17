import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "@/lib/test/assert.ts";
import { InvalidParamsException } from "@/ilos/common/index.ts";
import { assertOperatorsExist, resolveDeclaredTerritory } from "./externalCampaignReferences.ts";

describe("externalCampaignReferences", () => {
  const rejected = async (run: () => Promise<unknown>) => {
    const error = await assertRejects(run, InvalidParamsException);
    return error.rpcError?.data;
  };

  it("déduit le libellé du référentiel, jamais du corps", async () => {
    const repository = { territoryLabel: (_t: string, _c: string) => Promise.resolve("CC Exemple") };
    assert.deepStrictEqual(
      await resolveDeclaredTerritory(repository, { territory_type: "epci", territory_code: "200000000" }),
      {
        territory_type: "epci",
        territory_code: "200000000",
        territory_label: "CC Exemple",
      },
    );
  });

  it("refuse un code inconnu avec un message rattaché à territory_code", async () => {
    const repository = { territoryLabel: () => Promise.resolve(null) };
    assert.deepStrictEqual(
      await rejected(() => resolveDeclaredTerritory(repository, { territory_type: "com", territory_code: "99999" })),
      [
        "territory_code : Code inconnu dans le référentiel géographique pour le type com",
      ],
    );
    assert.deepStrictEqual(
      await rejected(() => resolveDeclaredTerritory(repository, { territory_type: "custom", territory_code: "4" })),
      [
        "territory_code : Territoire RPC inconnu",
      ],
    );
  });

  it("liste les opérateurs inconnus, et ne requête pas sans opérateur", async () => {
    await assertOperatorsExist({ unknownOperatorIds: () => Promise.resolve([]) }, [1, 2]);
    await assertOperatorsExist({ unknownOperatorIds: () => Promise.reject(new Error("pas d'appel")) }, []);
    assert.deepStrictEqual(
      await rejected(() => assertOperatorsExist({ unknownOperatorIds: () => Promise.resolve([7, 9]) }, [1, 7, 9])),
      [
        "operator_ids : Opérateurs inconnus : 7, 9",
      ],
    );
  });
});
