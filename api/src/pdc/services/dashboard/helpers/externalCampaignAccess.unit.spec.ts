import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertThrows } from "#/lib/test/assert.ts";
import { ConflictException, ForbiddenException } from "#/ilos/common/index.ts";
import {
  actorOf,
  assertCanCreate,
  assertCanWrite,
  callerOf,
  registryActorOf,
  viewedAs,
  withTerritory,
} from "./externalCampaignAccess.ts";

describe("externalCampaignAccess", () => {
  const registry = callerOf({
    call: { user: { permissions: ["registry.external_campaign.update"], operator_id: 3 } },
  });
  const operator3 = callerOf({
    call: { user: { permissions: ["operator.external_campaign.update"], operator_id: 3 } },
  });
  const territory7 = withTerritory(
    callerOf({
      call: { user: { permissions: ["territory.external_campaign.update"], operator_id: null, territory_id: 7 } },
    }),
    { territory_type: "aom", territory_code: "200046977", territory_label: "AOM 7" },
  );
  const onAom7 = { territory_type: "aom", territory_code: "200046977" };
  const elsewhere = { territory_type: "aom", territory_code: "200067999" };
  const mono = {
    ...elsewhere,
    operator_ids: [3],
    created_by_operator_id: 3,
    created_by_territory_id: null,
    status: "draft" as const,
  };
  const multi = {
    ...elsewhere,
    operator_ids: [3, 5],
    created_by_operator_id: null,
    created_by_territory_id: null,
    status: "draft" as const,
  };
  const byTerritory = {
    ...onAom7,
    operator_ids: [3, 5],
    created_by_operator_id: null,
    created_by_territory_id: 7,
    status: "draft" as const,
  };
  const byOperatorOnAom7 = {
    ...onAom7,
    operator_ids: [3],
    created_by_operator_id: 3,
    created_by_territory_id: null,
    status: "draft" as const,
  };

  it("reconnaît l'équipe RPC par sa permission, même avec un operator_id en session", () => {
    assert.deepStrictEqual(registry, { registry: true, operator_id: 3, territory_id: null, territory: null });
    assert.deepStrictEqual(operator3, { registry: false, operator_id: 3, territory_id: null, territory: null });
    assert.deepStrictEqual(territory7.territory_id, 7);
  });

  it("ignore le territory_id d'un appelant opérateur", () => {
    const both = callerOf({ call: { user: { permissions: [], operator_id: 3, territory_id: 7 } } });
    assert.deepStrictEqual(both.territory_id, null);
  });

  it("laisse l'équipe RPC créer une campagne multi-opérateurs", () => {
    assertCanCreate([3, 5], registry);
  });

  it("laisse un territoire créer une campagne multi-opérateurs", () => {
    assertCanCreate([3, 5], territory7);
  });

  it("laisse un opérateur créer une campagne dont il est le seul opérateur", () => {
    assertCanCreate([3], operator3);
  });

  it("refuse à un opérateur une campagne multi-opérateurs ou celle d'un autre", () => {
    assertThrows(() => assertCanCreate([3, 5], operator3), ForbiddenException);
    assertThrows(() => assertCanCreate([5], operator3), ForbiddenException);
  });

  it("refuse un appelant sans opérateur, territoire ni permission RPC", () => {
    assertThrows(
      () => assertCanCreate([3], { registry: false, operator_id: null, territory_id: null, territory: null }),
      ForbiddenException,
    );
  });

  it("laisse un opérateur modifier sa campagne mono-opérateur sans la rendre multi", () => {
    assertCanWrite(mono, [3], operator3);
    assertThrows(() => assertCanWrite(mono, [3, 5], operator3), ForbiddenException);
  });

  it("refuse à un opérateur de modifier une campagne multi-opérateurs où il est listé", () => {
    assertThrows(() => assertCanWrite(multi, [3], operator3), ForbiddenException);
    assertThrows(() => assertCanWrite(byTerritory, [3], operator3), ForbiddenException);
  });

  it("refuse à un opérateur une campagne mono-opérateur créée par l'équipe RPC", () => {
    const byRegistry = { ...multi, operator_ids: [3] };
    assertThrows(() => assertCanWrite(byRegistry, [3], operator3), ForbiddenException);
  });

  it("laisse un territoire modifier les campagnes de son territoire, quel qu'en soit l'auteur", () => {
    assertCanWrite(byTerritory, [5], territory7);
    assertCanWrite(byOperatorOnAom7, [3, 5], territory7);
    assertThrows(() => assertCanWrite(multi, [3], territory7), ForbiddenException);
    assertThrows(() => assertCanWrite(mono, [3], territory7), ForbiddenException);
  });

  it("garde à un territoire sans équivalent datalake les seules campagnes qu'il a saisies", () => {
    const unresolved = withTerritory(
      callerOf({ call: { user: { permissions: [], operator_id: null, territory_id: 7 } } }),
      null,
    );
    assertCanWrite(byTerritory, [5], unresolved);
    assertThrows(() => assertCanWrite(byOperatorOnAom7, [3], unresolved), ForbiddenException);
  });

  it("laisse l'équipe RPC tout modifier", () => {
    assertCanWrite(multi, [5], registry);
  });

  it("réserve une campagne publiée à l'équipe RPC : 409 pour l'auteur, opérateur ou territoire", () => {
    const published = (row: Parameters<typeof assertCanWrite>[0]) => ({ ...row, status: "published" as const });
    assertCanWrite(published(mono), [3], registry);
    for (const [row, caller] of [[mono, operator3], [byTerritory, territory7]] as const) {
      const error = assertThrows(() => assertCanWrite(published(row), null, caller), ConflictException);
      assert.deepStrictEqual(error.message, "Conflict");
      assert.deepStrictEqual(error.rpcError?.data, "Campagne publiée : contactez l'équipe RPC pour la modifier");
    }
    assertThrows(() => assertCanWrite(published(multi), null, operator3), ForbiddenException);
  });

  it("note l'auteur d'une action : utilisateur de la session, périmètre sauf pour l'équipe RPC", () => {
    const user = (u: object) => ({ call: { user: u } });
    assert.deepStrictEqual(actorOf(user({ _id: 9 }), operator3), { user_id: 9, operator_id: 3, territory_id: null });
    assert.deepStrictEqual(actorOf(user({}), operator3), { user_id: null, operator_id: 3, territory_id: null });
    assert.deepStrictEqual(actorOf(user({ _id: 9 }), territory7), { user_id: 9, operator_id: null, territory_id: 7 });
    assert.deepStrictEqual(actorOf(user({ _id: 1 }), registry), { user_id: 1, operator_id: null, territory_id: null });
    assert.deepStrictEqual(registryActorOf(user({ _id: 1 })), { user_id: 1, operator_id: null, territory_id: null });
  });

  it("liste pour l'équipe RPC en simulation comme l'opérateur ou le territoire simulé", () => {
    assert.deepStrictEqual(viewedAs(registry, { operator_id: 5 }), {
      registry: false,
      operator_id: 5,
      territory_id: null,
      territory: null,
    });
    assert.deepStrictEqual(viewedAs(registry, { territory_id: 7 }), {
      registry: false,
      operator_id: null,
      territory_id: 7,
      territory: null,
    });
    assert.deepStrictEqual(viewedAs(registry, {}), registry);
  });

  it("ignore l'opérateur ou le territoire demandé par un appelant hors équipe RPC", () => {
    assert.deepStrictEqual(viewedAs(operator3, { operator_id: 5, territory_id: 7 }), operator3);
    assert.deepStrictEqual(viewedAs(territory7, { operator_id: 5, territory_id: 8 }), territory7);
  });
});
