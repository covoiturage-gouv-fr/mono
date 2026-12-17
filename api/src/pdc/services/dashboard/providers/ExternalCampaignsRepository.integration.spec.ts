import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import { assertRejects, assertStringIncludes } from "#/lib/test/assert.ts";
import { ConflictException, NotFoundException } from "#/ilos/common/index.ts";
import sql from "#/lib/pg/sql.ts";
import { foldText } from "#/pdc/services/dashboard/helpers/externalCampaignTerritorySearch.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { LIMITS } from "#/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import type {
  ExternalCampaignActor,
  ExternalCampaignInput,
} from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { ExternalCampaignsRepository } from "./ExternalCampaignsRepository.ts";

describe("ExternalCampaignsRepository", () => {
  let db: DbContext;
  let repository: ExternalCampaignsRepository;
  let op1: number;
  let op2: number;
  const { before, after } = makeDbBeforeAfter();

  // Auteurs : un opérateur (avec ou sans utilisateur, une clé d'API n'en a pas), un territoire, l'équipe RPC.
  const by = (operator_id: number, user_id: number | null = null): ExternalCampaignActor => ({
    user_id,
    operator_id,
    territory_id: null,
  });
  const RPC: ExternalCampaignActor = { user_id: null, operator_id: null, territory_id: null };

  const campaign = (overrides: Partial<ExternalCampaignInput> = {}): ExternalCampaignInput => ({
    territory_type: "custom",
    territory_code: "36709",
    territory_label: "PETR Alsace du Nord",
    operator_ids: [op1],
    premiere_campagne: false,
    date_debut: "2026-01-01",
    date_fin: "2026-12-31",
    budget_incitations: 5000000,
    conducteur_montant_min_par_passager: 150,
    conducteur_montant_max_par_passager: 300,
    conducteur_montant_max_par_mois: null,
    conducteur_trajets_max_par_mois: null,
    passager_gratuite: true,
    passager_eligible_gratuite: "tous",
    passager_reduction_ticket: false,
    passager_eligibilite_reduction: null,
    passager_montant_ticket: null,
    passager_trajets_max_par_mois: null,
    zone_sens_des_trajets: "OU",
    zone_exclusion: false,
    zone_exclusion_liste: null,
    autre_exclusion: null,
    trajet_distance_min: 5,
    trajet_distance_max: 80,
    trajet_classe_preuve: ["B", "C"],
    lien_page_collectivite: null,
    autres_informations: null,
    ...overrides,
  });

  const validateFresh = async (uuid: string) => {
    const row = await repository.find(uuid);
    await repository.validate(uuid, row!.updated_at.toISOString(), null);
  };

  beforeAll(async () => {
    db = await before();
    repository = new ExternalCampaignsRepository(db.connection);
    // Le jeu de données de test insère des opérateurs avec des _id explicites : on recale la séquence.
    await db.connection.getClient().query(sql`
      SELECT setval(pg_get_serial_sequence('operator.operators', '_id'), (SELECT max(_id) FROM operator.operators))
    `);
    const { rows: ops } = await db.connection.getClient().query<{ _id: number }>(sql`
      INSERT INTO operator.operators (name, siret)
      VALUES ('Opérateur 1', '11111111100011'), ('Opérateur 2', '22222222200022')
      RETURNING _id
    `);
    [op1, op2] = ops.map((o) => o._id);
  });

  afterAll(async () => {
    await after(db);
  });

  it("crée une campagne en brouillon et la relit avec ses dates ISO", async () => {
    const { uuid } = await repository.create(campaign(), by(op1));
    const row = await repository.find(uuid);
    assert.deepStrictEqual(row?.uuid, uuid);
    assert.deepStrictEqual(row?.status, "draft");
    assert.deepStrictEqual(row?.created_by_operator_id, op1);
    assert.deepStrictEqual(row?.date_debut, "2026-01-01");
    assert.deepStrictEqual(row?.date_fin, "2026-12-31");
    assert.deepStrictEqual(row?.operator_ids, [op1]);
    assert.deepStrictEqual(row?.trajet_classe_preuve, ["B", "C"]);
  });

  it("refuse un doublon territoire + date de début pour le même auteur", async () => {
    const e = await assertRejects(
      () => repository.create(campaign(), by(op1)),
      ConflictException,
    );
    assertStringIncludes(e.rpcError?.data, "Vous avez déjà déclaré");
  });

  it("accepte le même territoire et la même date pour deux auteurs différents, un seul validé", async () => {
    const other = await repository.create(campaign({ operator_ids: [op2] }), by(op2));
    const [mine] = await repository.list({ operator_id: op1 });
    await validateFresh(mine.uuid);
    const e = await assertRejects(() => validateFresh(other.uuid), ConflictException);
    assertStringIncludes(e.rpcError?.data, "campagne validée existe déjà");
    assert.deepStrictEqual((await repository.find(other.uuid))?.status, "draft");
    await repository.delete(other.uuid, RPC, true);
    await repository.update({ ...campaign(), uuid: mine.uuid }, by(op1), false);
  });

  it("stocke un budget au-delà d'un int sous forme de nombre", async () => {
    const { uuid } = await repository.create(
      campaign({ territory_code: "36710", budget_incitations: 5_000_000_000 }),
      by(op1),
    );
    assert.deepStrictEqual((await repository.find(uuid))?.budget_incitations, 5_000_000_000);
    await repository.delete(uuid, RPC, true);
  });

  it("filtre par opérateur listé", async () => {
    await repository.create(
      campaign({ territory_code: "200067999", territory_type: "aom", operator_ids: [op1, op2] }),
      RPC,
    );
    assert.deepStrictEqual((await repository.list({ operator_id: op1 })).length, 2);
    assert.deepStrictEqual((await repository.list({ operator_id: op2 })).length, 1);
    assert.deepStrictEqual((await repository.list({})).length, 2);
  });

  it("valide puis repasse en brouillon à la modification", async () => {
    const [row] = await repository.list({ operator_id: op2 });
    await validateFresh(row.uuid);
    assert.deepStrictEqual((await repository.find(row.uuid))?.status, "validated");

    await repository.update(
      { ...campaign({ territory_code: "200067999", territory_type: "aom" }), uuid: row.uuid },
      by(op1),
      false,
    );
    const updated = await repository.find(row.uuid);
    assert.deepStrictEqual(updated?.status, "draft");
    assert.deepStrictEqual(updated?.validated_at, null);
    assert.deepStrictEqual(updated?.operator_ids, [op1]);
  });

  it("un PUT identique garde la campagne validée, un PUT modifié la repasse en brouillon", async () => {
    const { uuid } = await repository.create(
      campaign({ territory_code: "200067888", territory_type: "aom", operator_ids: [op1, op2] }),
      RPC,
    );
    await validateFresh(uuid);
    const before = await repository.find(uuid);

    await repository.update(
      {
        ...campaign({ territory_code: "200067888", territory_type: "aom", operator_ids: [op1, op2] }),
        uuid,
      },
      RPC,
      true,
    );
    const same = await repository.find(uuid);
    assert.deepStrictEqual(same?.status, "validated");
    assert.deepStrictEqual(same?.validated_at, before?.validated_at);

    await repository.update(
      {
        ...campaign({
          territory_code: "200067888",
          territory_type: "aom",
          operator_ids: [op1, op2],
          budget_incitations: 1,
        }),
        uuid,
      },
      RPC,
      true,
    );
    const changed = await repository.find(uuid);
    assert.deepStrictEqual(changed?.status, "draft");
    assert.deepStrictEqual(changed?.validated_at, null);
    await repository.delete(uuid, RPC, true);
  });

  it("refuse de valider une campagne modifiée depuis la lecture, ou absente", async () => {
    const { uuid } = await repository.create(
      campaign({ territory_code: "200067777", territory_type: "aom" }),
      by(op1),
    );
    const stale = (await repository.find(uuid))!.updated_at.toISOString();
    await repository.update(
      {
        ...campaign({ territory_code: "200067777", territory_type: "aom", budget_incitations: 2 }),
        uuid,
      },
      by(op1),
      false,
    );
    const e = await assertRejects(() => repository.validate(uuid, stale, null), ConflictException);
    assertStringIncludes(e.rpcError?.data, "modifiée depuis votre lecture");
    assert.deepStrictEqual((await repository.find(uuid))?.status, "draft");
    await assertRejects(
      () => repository.validate("8a9d2da9-39e3-4db7-be8e-12b4d2179fda", stale, null),
      NotFoundException,
    );
    await repository.delete(uuid, RPC, true);
  });

  it("supprime logiquement et libère le couple territoire + date", async () => {
    const [row] = await repository.list({ operator_id: op1 });
    await repository.delete(row.uuid, RPC, true);
    assert.deepStrictEqual(await repository.find(row.uuid), null);
    const e = await assertRejects(() => repository.delete(row.uuid, RPC, true), NotFoundException);
    assert.deepStrictEqual(e.rpcError?.data, "Campagne introuvable");
    await repository.create(
      { ...campaign(), territory_code: row.territory_code, territory_type: row.territory_type },
      by(op1),
    );
  });

  describe("territoires", () => {
    let aomGroup: number;
    let customGroup: number;

    beforeAll(async () => {
      const { rows: groups } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO territory.territory_group (name) VALUES ('AOM test'), ('Custom test') RETURNING _id
      `);
      [aomGroup, customGroup] = groups.map((g) => g._id);
      await db.connection.getClient().query(sql`
        INSERT INTO territory.territory_group_selector (territory_group_id, selector_type, selector_value)
        VALUES (${aomGroup}, 'aom', '200046977'), (${customGroup}, 'epci', '200067999'), (${customGroup}, 'epci', '200069730')
      `);
      await db.connection.getClient().query(sql`
        INSERT INTO territory.territory_perimeters (territory_id, version, arr, valid_from)
        VALUES (${customGroup}, 1, ARRAY['69123']::varchar[], '2026-01-01')
      `);
    });

    it("résout un sélecteur unique et un périmètre versionné vers les codes du datalake", async () => {
      assert.deepStrictEqual(await repository.resolveTerritory(aomGroup), {
        territory_type: "aom",
        territory_code: "200046977",
        territory_label: "AOM test",
      });
      assert.deepStrictEqual(await repository.resolveTerritory(customGroup), {
        territory_type: "custom",
        territory_code: String(customGroup),
        territory_label: "Custom test",
      });
      assert.deepStrictEqual(await repository.resolveTerritory(999999), null);
    });

    it("liste les campagnes saisies par le territoire ou portant sur lui", async () => {
      const resolved = await repository.resolveTerritory(aomGroup);
      await repository.create(
        campaign({ ...resolved!, date_debut: "2026-03-01", operator_ids: [op1, op2] }),
        { ...RPC, territory_id: aomGroup },
      );
      await repository.create(
        campaign({ ...resolved!, date_debut: "2026-06-01" }),
        by(op1),
      );
      const rows = await repository.list({ territory: { id: aomGroup, resolved } });
      assert.deepStrictEqual(rows.length, 2);
      assert.deepStrictEqual(rows.filter((r) => r.created_by_territory_id === aomGroup).length, 1);
      assert.deepStrictEqual((await repository.list({ territory: { id: customGroup, resolved: null } })).length, 0);
    });
  });

  describe("limites par auteur", () => {
    const max = LIMITS.campagnesParAuteur;
    let op3: number;
    const author = () => by(op3);
    const nth = (i: number) => campaign({ territory_code: String(100000 + i), operator_ids: [op3] });

    beforeAll(async () => {
      ({ rows: [{ _id: op3 }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO operator.operators (name, siret) VALUES ('Opérateur 3', '33333333300033') RETURNING _id
      `));
      for (let i = 0; i < max; i++) await repository.create(nth(i), author());
    });

    it("refuse la campagne au-delà du quota, une suppression libère une place", async () => {
      const e = await assertRejects(() => repository.create(nth(max), author()), ConflictException);
      assertStringIncludes(e.rpcError?.data, `${max} campagnes`);
      const [row] = await repository.list({ operator_id: op3, limit: 1 });
      await repository.delete(row.uuid, RPC, true);
      await repository.create(nth(max), author());
    });

    it("n'applique aucun quota à l'équipe RPC", async () => {
      await repository.create(
        campaign({ territory_code: "999999", operator_ids: [op3] }),
        RPC,
      );
    });

    it("pagine la liste : ordre stable, limite et décalage", async () => {
      const all = await repository.list({ operator_id: op3, limit: max });
      assert.deepStrictEqual(all.length, max);
      const page = await repository.list({ operator_id: op3, limit: 5, offset: 3 });
      assert.deepStrictEqual(page.map((r) => r.uuid), all.slice(3, 8).map((r) => r.uuid));
      assert.deepStrictEqual((await repository.list({ operator_id: op3, limit: max, offset: max })).length, 1);
    });
  });

  describe("cycle de vie", () => {
    let op4: number;
    let rpcUser: number;
    let nextDay = 0;
    // Une date de début neuve par test : aucune collision d'unicité entre les cas.
    const fresh = (overrides: Partial<ExternalCampaignInput> = {}) =>
      campaign({
        territory_code: "55555",
        date_debut: `2030-01-${String(++nextDay).padStart(2, "0")}`,
        date_fin: null,
        ...overrides,
      });
    const stamp = async (uuid: string) => (await repository.find(uuid))!.updated_at.toISOString();
    const message = async (run: () => Promise<unknown>) =>
      (await assertRejects(run, ConflictException)).rpcError?.data as string;

    beforeAll(async () => {
      ({ rows: [{ _id: op4 }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO operator.operators (name, siret) VALUES ('Opérateur 4', '44444444400044') RETURNING _id
      `));
      ({ rows: [{ _id: rpcUser }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO auth.users (email, firstname, lastname, role) VALUES ('rpc@example.org', 'R', 'P', 'registry.admin') RETURNING _id
      `));
    });

    it("refuse un brouillon avec un motif, visible en lecture, puis l'auteur corrige et resoumet", async () => {
      const input = fresh({ operator_ids: [op4] });
      const { uuid } = await repository.create(input, by(op4));
      await repository.reject(uuid, await stamp(uuid), "Doublon de la campagne 12", rpcUser);
      const rejected = await repository.find(uuid);
      assert.deepStrictEqual(rejected?.status, "rejected");
      assert.deepStrictEqual(rejected?.rejection_reason, "Doublon de la campagne 12");
      assert.deepStrictEqual(rejected?.rejected_by, rpcUser);

      // Même contenu : la resoumission repasse quand même en brouillon et efface le motif.
      const { status } = await repository.update({ ...input, uuid }, by(op4), false);
      assert.deepStrictEqual(status, "draft");
      const resubmitted = await repository.find(uuid);
      assert.deepStrictEqual(resubmitted?.status, "draft");
      assert.deepStrictEqual(resubmitted?.rejection_reason, null);
      assert.deepStrictEqual(resubmitted?.rejected_by, rpcUser);
      await repository.delete(uuid, by(op4), false);
    });

    it("ne refuse que depuis le brouillon, avec le verrou optimiste", async () => {
      const { uuid } = await repository.create(fresh({ operator_ids: [op4] }), by(op4));
      const stale = await stamp(uuid);
      await repository.update({ ...fresh({ operator_ids: [op4] }), uuid, budget_incitations: 7 }, by(op4), false);
      assertStringIncludes(
        await message(async () => repository.reject(uuid, stale, "motif", rpcUser)),
        "modifiée depuis votre lecture",
      );
      await validateFresh(uuid);
      assertStringIncludes(
        await message(async () => repository.reject(uuid, await stamp(uuid), "motif", rpcUser)),
        "ne peut plus être refusée",
      );
      await repository.delete(uuid, RPC, true);
    });

    it("ne valide pas une campagne refusée", async () => {
      const { uuid } = await repository.create(fresh({ operator_ids: [op4] }), by(op4));
      await repository.reject(uuid, await stamp(uuid), "motif", rpcUser);
      assertStringIncludes(await message(async () => repository.validate(uuid, await stamp(uuid), rpcUser)), "refusée");
      await repository.delete(uuid, RPC, true);
    });

    it("publie depuis validée seulement, avec le verrou optimiste", async () => {
      const { uuid } = await repository.create(fresh({ operator_ids: [op4] }), by(op4));
      assertStringIncludes(
        await message(async () => repository.publish(uuid, await stamp(uuid), rpcUser)),
        "doit être validée",
      );
      await validateFresh(uuid);
      const stale = await stamp(uuid);
      await repository.update({ ...fresh({ operator_ids: [op4] }), uuid, budget_incitations: 8 }, by(op4), false);
      assert.deepStrictEqual((await repository.find(uuid))?.status, "draft");
      await validateFresh(uuid);
      assertStringIncludes(
        await message(async () => repository.publish(uuid, stale, rpcUser)),
        "modifiée depuis votre lecture",
      );
      await repository.publish(uuid, await stamp(uuid), rpcUser);
      const published = await repository.find(uuid);
      assert.deepStrictEqual([published?.status, published?.published_by], ["published", rpcUser]);
      assertStringIncludes(
        await message(async () => repository.publish(uuid, await stamp(uuid), rpcUser)),
        "déjà publiée",
      );
      await repository.delete(uuid, RPC, true);
    });

    it("réserve une campagne publiée à l'équipe RPC : 409 en modification et suppression, statut conservé", async () => {
      const input = fresh({ operator_ids: [op4] });
      const { uuid } = await repository.create(input, by(op4));
      await validateFresh(uuid);
      await repository.publish(uuid, await stamp(uuid), rpcUser);

      const PUBLISHED = "Campagne publiée : contactez l'équipe RPC pour la modifier";
      assert.deepStrictEqual(
        await message(async () => repository.update({ ...input, uuid }, by(op4), false)),
        PUBLISHED,
      );
      assert.deepStrictEqual(await message(async () => repository.delete(uuid, by(op4), false)), PUBLISHED);

      const { status } = await repository.update({ ...input, uuid, budget_incitations: 9 }, RPC, true);
      assert.deepStrictEqual(status, "published");
      assert.deepStrictEqual((await repository.find(uuid))?.budget_incitations, 9);
      await repository.delete(uuid, RPC, true);
      assert.deepStrictEqual(await repository.find(uuid), null);
    });

    it("une publiée garde sa place unique : une autre campagne ne peut pas être validée sur le même territoire et la même date", async () => {
      const input = fresh({ operator_ids: [op4] });
      const first = await repository.create(input, by(op4));
      const second = await repository.create(input, by(op1));
      await validateFresh(first.uuid);
      await repository.publish(first.uuid, await stamp(first.uuid), rpcUser);
      assertStringIncludes(await message(async () => validateFresh(second.uuid)), "campagne validée existe déjà");
      await repository.delete(first.uuid, RPC, true);
      await repository.delete(second.uuid, RPC, true);
    });

    it("confond epci et aom : un même SIREN ne donne pas deux campagnes, ni pour un auteur ni à la validation", async () => {
      const siren = { territory_code: "200055555", date_debut: "2031-01-01", date_fin: null, operator_ids: [op4] };
      const epci = await repository.create(campaign({ ...siren, territory_type: "epci" }), by(op4));
      assertStringIncludes(
        await message(async () => repository.create(campaign({ ...siren, territory_type: "aom" }), by(op4))),
        "Vous avez déjà déclaré",
      );
      // Autre auteur : accepté en brouillon, mais une seule validation.
      const aom = await repository.create(campaign({ ...siren, territory_type: "aom" }), by(op1));
      await validateFresh(epci.uuid);
      assertStringIncludes(await message(async () => validateFresh(aom.uuid)), "campagne validée existe déjà");
      await repository.delete(epci.uuid, RPC, true);
      await repository.delete(aom.uuid, RPC, true);
    });
  });

  describe("traçabilité", () => {
    let user: number;
    let user2: number;
    const row = async (uuid: string) =>
      (await db.connection.getClient().query<Record<string, number | boolean | null>>(sql`
        SELECT created_by_user_id, created_by_operator_id, updated_by_user_id, updated_by_operator_id, updated_by_territory_id,
          deleted_by_user_id, deleted_by_operator_id, deleted_by_territory_id, deleted_at IS NOT NULL AS deleted
        FROM policy.external WHERE uuid = ${uuid}
      `)).rows[0];

    beforeAll(async () => {
      ({ rows: [{ _id: user }, { _id: user2 }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO auth.users (email, firstname, lastname, role)
        VALUES ('a@example.org', 'A', 'A', 'operator.admin'), ('b@example.org', 'B', 'B', 'operator.admin') RETURNING _id
      `));
    });

    it("retrouve l'auteur de la création, de chaque modification et de la suppression logique", async () => {
      const input = campaign({
        territory_code: "66666",
        date_debut: "2032-01-01",
        date_fin: null,
        operator_ids: [op1],
      });
      const { uuid } = await repository.create(input, by(op1, user));
      assert.deepStrictEqual(await row(uuid), {
        created_by_user_id: user,
        created_by_operator_id: op1,
        updated_by_user_id: null,
        updated_by_operator_id: null,
        updated_by_territory_id: null,
        deleted_by_user_id: null,
        deleted_by_operator_id: null,
        deleted_by_territory_id: null,
        deleted: false,
      });
      const listed = await repository.find(uuid);
      assert.deepStrictEqual([listed?.created_by_user_id, listed?.updated_by_user_id], [user, null]);

      // Un PUT sans changement ne touche ni updated_at ni l'auteur de la dernière modification.
      await repository.update({ ...input, uuid }, by(op1, user2), false);
      assert.deepStrictEqual((await row(uuid)).updated_by_user_id, null);

      // Une clé d'API n'a pas d'utilisateur : l'opérateur est tracé.
      await repository.update({ ...input, uuid, budget_incitations: 3 }, by(op1), false);
      assert.deepStrictEqual([(await row(uuid)).updated_by_user_id, (await row(uuid)).updated_by_operator_id], [
        null,
        op1,
      ]);
      await repository.update({ ...input, uuid, budget_incitations: 4 }, by(op1, user2), false);
      assert.deepStrictEqual((await repository.find(uuid))?.updated_by_user_id, user2);

      await repository.delete(uuid, by(op1, user), false);
      const deleted = await row(uuid);
      assert.deepStrictEqual([deleted.deleted, deleted.deleted_by_user_id, deleted.deleted_by_operator_id], [
        true,
        user,
        op1,
      ]);
      assert.deepStrictEqual(await repository.find(uuid), null);
    });

    it("retrouve l'auteur d'une suppression par un territoire", async () => {
      const { rows: [{ _id: group }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO territory.territory_group (name) VALUES ('Territoire traçabilité') RETURNING _id
      `);
      const { uuid } = await repository.create(
        campaign({ territory_code: "77777", date_debut: "2032-02-01", date_fin: null }),
        { user_id: user, operator_id: null, territory_id: group },
      );
      await repository.delete(uuid, { user_id: user, operator_id: null, territory_id: group }, false);
      assert.deepStrictEqual((await row(uuid)).deleted_by_territory_id, group);
    });

    it("refuse l'état incohérent d'un motif sans refus", async () => {
      const { uuid } = await repository.create(
        campaign({ territory_code: "88888", date_debut: "2032-03-01", date_fin: null }),
        RPC,
      );
      await assertRejects(() =>
        db.connection.getClient().query(sql`UPDATE policy.external SET rejection_reason = 'x' WHERE uuid = ${uuid}`)
      );
      await repository.delete(uuid, RPC, true);
    });
  });

  describe("références", () => {
    beforeAll(async () => {
      await db.connection.getClient().query(sql`
        INSERT INTO geo.perimeters
        SELECT (jsonb_populate_record(p, jsonb_build_object(
          'id', (SELECT MAX(id) + 1 FROM geo.perimeters), 'com', '99001', 'epci', '299999999', 'l_epci', 'CC Test',
          'aom', '299999998', 'l_aom', 'AOM Test', 'dep', '99', 'l_dep', 'Département Test', 'reg', '98',
          'l_reg', 'Région Test', 'l_com', 'Commune Test', 'country', '99135', 'l_country', 'Pays Test'
        ))).*
        FROM geo.perimeters p WHERE p.year = geo.get_latest_millesime() LIMIT 1
      `);
    });

    it("déduit le libellé du millésime le plus récent du référentiel, pour chaque type géographique", async () => {
      assert.deepStrictEqual(await repository.territoryLabel("com", "99001"), "Commune Test");
      assert.deepStrictEqual(await repository.territoryLabel("epci", "299999999"), "CC Test");
      assert.deepStrictEqual(await repository.territoryLabel("aom", "299999998"), "AOM Test");
      assert.deepStrictEqual(await repository.territoryLabel("dep", "99"), "Département Test");
      assert.deepStrictEqual(await repository.territoryLabel("reg", "98"), "Région Test");
      assert.deepStrictEqual(await repository.territoryLabel("country", "99135"), "Pays Test");
    });

    it("refuse un code inconnu, ou connu seulement sous un autre type", async () => {
      assert.deepStrictEqual(await repository.territoryLabel("com", "99002"), null);
      assert.deepStrictEqual(await repository.territoryLabel("epci", "299999998"), null);
    });

    it("déduit le nom du territoire RPC pour custom, sans tenir compte d'un territoire supprimé", async () => {
      const { rows: [{ _id: live }, { _id: gone }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO territory.territory_group (name, deleted_at) VALUES ('Territoire RPC', NULL), ('Supprimé', now()) RETURNING _id
      `);
      assert.deepStrictEqual(await repository.territoryLabel("custom", String(live)), "Territoire RPC");
      assert.deepStrictEqual(await repository.territoryLabel("custom", String(gone)), null);
      assert.deepStrictEqual(await repository.territoryLabel("custom", "2147483647"), null);
    });

    it("liste les opérateurs inconnus ou supprimés", async () => {
      const { rows: [{ _id: removed }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO operator.operators (name, siret, deleted_at) VALUES ('Supprimé', '55555555500055', now()) RETURNING _id
      `);
      assert.deepStrictEqual(await repository.unknownOperatorIds([op1, op2]), []);
      assert.deepStrictEqual(
        await repository.unknownOperatorIds([removed, op1, 2147483000]),
        [removed, 2147483000],
      );
      assert.deepStrictEqual(await repository.unknownOperatorIds([]), []);
    });
  });

  describe("recherche de territoires", () => {
    // Libellés « Zorb… » : aucune collision avec le jeu de données de test.
    const perimeter = (columns: Record<string, string | null>, yearOffset = 0) =>
      db.connection.getClient().query(sql`
        INSERT INTO geo.perimeters
        SELECT (jsonb_populate_record(p, ${
        JSON.stringify({
          id: 0,
          year: 0,
          com: null,
          l_com: null,
          epci: null,
          l_epci: null,
          aom: null,
          l_aom: null,
          dep: null,
          l_dep: null,
          reg: null,
          l_reg: null,
          country: null,
          l_country: null,
          ...columns,
        })
      }::jsonb || jsonb_build_object(
          'id', (SELECT MAX(id) + 1 FROM geo.perimeters), 'year', geo.get_latest_millesime() - ${yearOffset}::int
        ))).*
        FROM geo.perimeters p WHERE p.year = geo.get_latest_millesime() LIMIT 1
      `);
    const search = (q: string, types?: string[], limit = 20, offset = 0) =>
      repository.searchTerritories({
        q,
        types: (types ?? ["com", "epci", "aom", "dep", "reg", "country", "custom"]) as never,
        limit,
        offset,
      });
    const codes = (rows: { territory_type: string; territory_code: string }[]) =>
      rows.map((r) => `${r.territory_type}:${r.territory_code}`);
    let groupId: number;

    beforeAll(async () => {
      await perimeter({ com: "99201", l_com: "Saint-Zorbé-sur-Test" });
      await perimeter({ com: "99202", l_com: "L'Isle-Zorbée" });
      await perimeter({ com: "99203", l_com: "Bœuf-Zorbland" });
      await perimeter({ com: "99204", l_com: "Zorba" });
      await perimeter({ com: "99206", l_com: "Zorba 99204" });
      await perimeter({ com: "99205", l_com: "Zorbancienne" }, 1);
      await perimeter({ com: "99207", l_com: "Saint-Zorbé" });
      await perimeter({ com: "99208", l_com: "Zorbé" });
      await perimeter({ com: "99209", l_com: "Zorbés-la-Forêt" });
      await perimeter({ com: "ZZZ99", l_com: "Zorb Code Invalide" });
      await perimeter({ epci: "299999201", l_epci: "CC Zorbaland", aom: "299999202", l_aom: "AOM Zorbaland" });
      await perimeter({ dep: "96", l_dep: "Zorbadép", reg: "97", l_reg: "Zorbarégion" });
      await perimeter({ country: "99299", l_country: "Zorbanie" });
      await perimeter({ com: "99210", l_com: "Stenay-Zorq" });
      await perimeter({ com: "99211", l_com: "Zorqstraße" });
      await perimeter({ com: "99212", l_com: "Łodz-Zorq" });
      await perimeter({ country: "99100", l_country: "Zorqfrance" });
      await db.connection.getClient().query(sql`SELECT geo.refresh_territory_search()`);
      // Après le rafraîchissement : les territoires RPC passent par le déclencheur.
      ({ rows: [{ _id: groupId }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO territory.territory_group (name) VALUES ('Zorbaterritoire') RETURNING _id
      `));
      await db.connection.getClient().query(
        sql`INSERT INTO territory.territory_group (name, deleted_at) VALUES ('Zorbasupprimé', now())`,
      );
    });

    it("ignore casse, accents, tirets et apostrophes", async () => {
      for (const q of ["saint zorbe", "SAINT-ZORBÉ", "saint-zorbe-sur", "zorbé"]) {
        assert.deepStrictEqual(codes(await search(q, ["com"])).includes("com:99201"), true, q);
      }
      assert.deepStrictEqual(codes(await search("l'isle zorbee", ["com"])), ["com:99202"]);
      assert.deepStrictEqual(codes(await search("isle", ["com"])).includes("com:99202"), true);
    });

    it("st trouve Saint et St…, st-etienne trouve Saint-Étienne", async () => {
      const found = codes(await search("st zorq", ["com"], 100));
      assert.deepStrictEqual(found, ["com:99210"]);
      assert.deepStrictEqual(codes(await search("st zorbe", ["com"], 100)).includes("com:99201"), true);
      assert.deepStrictEqual(codes(await search("st-zorbe-sur", ["com"])), ["com:99201"]);
    });

    it("plie ß et ł, saisie pleine chasse ou décomposée", async () => {
      assert.deepStrictEqual(codes(await search("zorqstrasse", ["com"])), ["com:99211"]);
      assert.deepStrictEqual(codes(await search("ZORQSTRAßE", ["com"])), ["com:99211"]);
      assert.deepStrictEqual(codes(await search("lodz zorq", ["com"])), ["com:99212"]);
      assert.deepStrictEqual(codes(await search("ｌodz zorq", ["com"])), ["com:99212"]);
    });

    it("exclut 99100, doublon de la France (XXXXX)", async () => {
      assert.deepStrictEqual(codes(await search("zorqfrance", ["country"])), []);
      assert.deepStrictEqual(codes(await search("99100", ["country"])), []);
    });

    it("plie œ en oe", async () => {
      assert.deepStrictEqual(codes(await search("boeuf zorb", ["com"])), ["com:99203"]);
      assert.deepStrictEqual(codes(await search("Bœuf", ["com"])).includes("com:99203"), true);
    });

    it("tous les mots doivent correspondre, chacun en préfixe", async () => {
      assert.deepStrictEqual(codes(await search("saint inconnu", ["com"])), []);
      assert.deepStrictEqual(codes(await search("orbland", ["com"])), []);
      assert.deepStrictEqual((await search("zorbal", ["epci"])).map((r) => r.territory_label), ["CC Zorbaland"]);
    });

    it("ne cherche que le millésime le plus récent et les codes acceptés à la création", async () => {
      const found = codes(await search("zorb", ["com"], 100));
      assert.deepStrictEqual(found.includes("com:99205"), false);
      assert.deepStrictEqual(found.includes("com:ZZZ99"), false);
      assert.deepStrictEqual(found.includes("com:99201"), true);
    });

    it("code exact d'abord, puis libellé", async () => {
      assert.deepStrictEqual(codes(await search("99204", ["com"])), ["com:99204", "com:99206"]);
      assert.deepStrictEqual(codes(await search("299999201")), ["epci:299999201"]);
      assert.deepStrictEqual(codes(await search("96", ["dep"])), ["dep:96"]);
    });

    it("filtre par type, y compris custom (territoire non supprimé, code = identifiant)", async () => {
      assert.deepStrictEqual(codes(await search("zorbaland", ["epci"])), ["epci:299999201"]);
      assert.deepStrictEqual(codes(await search("zorbaland", ["aom"])), ["aom:299999202"]);
      assert.deepStrictEqual(codes(await search("zorbaland")).sort(), ["aom:299999202", "epci:299999201"]);
      assert.deepStrictEqual(codes(await search("zorbaterritoire")), [`custom:${groupId}`]);
      assert.deepStrictEqual(codes(await search("zorbasupprimé")), []);
      assert.deepStrictEqual(codes(await search("zorbanie", ["country"])), ["country:99299"]);
      assert.deepStrictEqual(codes(await search("zorbarégion", ["reg"])), ["reg:97"]);
    });

    it("libellé le plus court d'abord à pertinence égale, pagination stable", async () => {
      const all = await search("zorba", ["com"], 100);
      assert.deepStrictEqual(codes(all).slice(0, 2), ["com:99204", "com:99206"]);
      const paged = [
        ...(await search("zorba", ["com"], 2, 0)),
        ...(await search("zorba", ["com"], 2, 2)),
      ];
      assert.deepStrictEqual(codes(paged), codes(all).slice(0, 4));
      assert.deepStrictEqual(await search("zorba", ["com"], 5, 1000), []);
    });

    it("libellé égal à la saisie, puis commençant par la saisie, avant la pertinence", async () => {
      assert.deepStrictEqual(codes(await search("zorbe", ["com"])).slice(0, 2), ["com:99208", "com:99209"]);
      assert.deepStrictEqual(codes(await search("saint zorbe", ["com"])).slice(0, 2), ["com:99207", "com:99201"]);
    });

    it("st et ste sont développés", async () => {
      assert.deepStrictEqual(codes(await search("st-zorbe", ["com"])).slice(0, 2), ["com:99207", "com:99201"]);
    });

    it("une saisie hostile ou sans mot ne plante pas", async () => {
      for (const q of ["'):*|!", "x'); DROP TABLE geo.perimeters;--", "\\", "a".repeat(64), "é", "&&", "!", "<->"]) {
        await search(q);
      }
      assert.deepStrictEqual(codes(await search("'):*|!")), []);
      assert.deepStrictEqual(codes(await search("12\u0000")), []);
    });

    it("tout territoire proposé est accepté par territoryLabel, avec le même libellé", async () => {
      const found = await search("zorb", undefined, 100);
      assert.deepStrictEqual(found.length >= 10, true);
      for (const r of found) {
        assert.deepStrictEqual(
          await repository.territoryLabel(r.territory_type, r.territory_code),
          r.territory_label,
          r.territory_code,
        );
      }
    });

    it("geo.fold_label plie comme foldText", async () => {
      for (
        const label of [
          "Saint-Étienne",
          "Bœuf Æon Straße",
          "Łódź Đà Tromsø",
          "Tōkyō Ālī Īle Ūr",
          "İstanbul ıstanbul",
          "ÇA",
        ]
      ) {
        const { rows: [row] } = await db.connection.getClient().query<{ folded: string }>(
          sql`SELECT geo.fold_label(${label}::text) AS folded`,
        );
        assert.deepStrictEqual(row.folded, foldText(label), label);
      }
    });

    it("la table contient un libellé par type et code, 99100 et codes refusés exclus", async () => {
      const { rows } = await db.connection.getClient().query<{ type: string; code: string }>(sql`
        SELECT type, code FROM geo.territory_search WHERE label ILIKE '%zorq%' OR label ILIKE '%invalide%'
      `);
      assert.deepStrictEqual(rows.map((r) => `${r.type}:${r.code}`).sort(), ["com:99210", "com:99211", "com:99212"]);
      const { rows: [dup] } = await db.connection.getClient().query<{ count: number }>(sql`
        SELECT count(*)::int AS count FROM (SELECT 1 FROM geo.territory_search GROUP BY type, code HAVING count(*) > 1) d
      `);
      assert.deepStrictEqual(dup.count, 0);
    });

    it("territoires RPC : création, renommage, suppression logique et physique suivent la table", async () => {
      const { rows: [{ _id }] } = await db.connection.getClient().query<{ _id: number }>(sql`
        INSERT INTO territory.territory_group (name) VALUES ('Zorbasync') RETURNING _id
      `);
      assert.deepStrictEqual(codes(await search("zorbasync")), [`custom:${_id}`]);

      await db.connection.getClient().query(
        sql`UPDATE territory.territory_group SET name = 'Zorbarenomme' WHERE _id = ${_id}`,
      );
      assert.deepStrictEqual(codes(await search("zorbasync")), []);
      assert.deepStrictEqual(codes(await search("zorbarenomme")), [`custom:${_id}`]);

      await db.connection.getClient().query(
        sql`UPDATE territory.territory_group SET deleted_at = now() WHERE _id = ${_id}`,
      );
      assert.deepStrictEqual(codes(await search("zorbarenomme")), []);

      await db.connection.getClient().query(
        sql`UPDATE territory.territory_group SET deleted_at = NULL WHERE _id = ${_id}`,
      );
      assert.deepStrictEqual(codes(await search("zorbarenomme")), [`custom:${_id}`]);
      await db.connection.getClient().query(sql`DELETE FROM territory.territory_group WHERE _id = ${_id}`);
      assert.deepStrictEqual(codes(await search("zorbarenomme")), []);
    });

    it("un nouveau millésime n'est cherché qu'après rafraîchissement, jamais au-delà de territoryLabel", async () => {
      await perimeter({ com: "99301", l_com: "Zorbnouveau" }, -1);
      try {
        assert.deepStrictEqual(codes(await search("zorbnouveau", ["com"])), []);
        await db.connection.getClient().query(sql`SELECT geo.refresh_territory_search()`);
        assert.deepStrictEqual(codes(await search("zorbnouveau", ["com"])), ["com:99301"]);
        assert.deepStrictEqual(codes(await search("zorbe", ["com"])), []);
        assert.deepStrictEqual(await repository.territoryLabel("com", "99301"), "Zorbnouveau");
      } finally {
        await db.connection.getClient().query(sql`DELETE FROM geo.perimeters WHERE com = '99301'`);
        await db.connection.getClient().query(sql`SELECT geo.refresh_territory_search()`);
      }
      assert.deepStrictEqual(codes(await search("zorbe", ["com"])).includes("com:99208"), true);
    });
  });
});
