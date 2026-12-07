import { assertEquals, assertRejects, assertStringIncludes } from "dep:assert";
import { afterAll, beforeAll, describe, it } from "dep:testing-bdd";
import { ConflictException, NotFoundException } from "@/ilos/common/index.ts";
import sql from "@/lib/pg/sql.ts";
import { DenoDbContext, makeDenoDbBeforeAfter } from "@/pdc/providers/test/index.ts";
import { type CreateExternalCampaign, LIMITS } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";
import { ExternalCampaignsRepository } from "./ExternalCampaignsRepository.ts";

describe("ExternalCampaignsRepository", () => {
  let db: DenoDbContext;
  let repository: ExternalCampaignsRepository;
  let op1: number;
  let op2: number;
  const { before, after } = makeDenoDbBeforeAfter();

  const campaign = (overrides: Partial<CreateExternalCampaign> = {}): CreateExternalCampaign => ({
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
    await db.connection.query(sql`
      SELECT setval(pg_get_serial_sequence('operator.operators', '_id'), (SELECT max(_id) FROM operator.operators))
    `);
    const ops = await db.connection.query<{ _id: number }>(sql`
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
    const { uuid } = await repository.create(campaign(), { operator_id: op1, territory_id: null });
    const row = await repository.find(uuid);
    assertEquals(row?.uuid, uuid);
    assertEquals(row?.status, "draft");
    assertEquals(row?.created_by_operator_id, op1);
    assertEquals(row?.date_debut, "2026-01-01");
    assertEquals(row?.date_fin, "2026-12-31");
    assertEquals(row?.operator_ids, [op1]);
    assertEquals(row?.trajet_classe_preuve, ["B", "C"]);
  });

  it("refuse un doublon territoire + date de début pour le même auteur", async () => {
    const e = await assertRejects(
      () => repository.create(campaign(), { operator_id: op1, territory_id: null }),
      ConflictException,
    );
    assertStringIncludes(e.rpcError?.data, "Vous avez déjà déclaré");
  });

  it("accepte le même territoire et la même date pour deux auteurs différents, un seul validé", async () => {
    const other = await repository.create(campaign({ operator_ids: [op2] }), { operator_id: op2, territory_id: null });
    const [mine] = await repository.list({ operator_id: op1 });
    await validateFresh(mine.uuid);
    const e = await assertRejects(() => validateFresh(other.uuid), ConflictException);
    assertStringIncludes(e.rpcError?.data, "campagne validée existe déjà");
    assertEquals((await repository.find(other.uuid))?.status, "draft");
    await repository.delete(other.uuid);
    await repository.update({ ...campaign(), uuid: mine.uuid });
  });

  it("stocke un budget au-delà d'un int sous forme de nombre", async () => {
    const { uuid } = await repository.create(
      campaign({ territory_code: "36710", budget_incitations: 5_000_000_000 }),
      { operator_id: op1, territory_id: null },
    );
    assertEquals((await repository.find(uuid))?.budget_incitations, 5_000_000_000);
    await repository.delete(uuid);
  });

  it("filtre par opérateur listé", async () => {
    await repository.create(
      campaign({ territory_code: "200067999", territory_type: "aom", operator_ids: [op1, op2] }),
      { operator_id: null, territory_id: null },
    );
    assertEquals((await repository.list({ operator_id: op1 })).length, 2);
    assertEquals((await repository.list({ operator_id: op2 })).length, 1);
    assertEquals((await repository.list({})).length, 2);
  });

  it("valide puis repasse en brouillon à la modification", async () => {
    const [row] = await repository.list({ operator_id: op2 });
    await validateFresh(row.uuid);
    assertEquals((await repository.find(row.uuid))?.status, "validated");

    await repository.update({ ...campaign({ territory_code: "200067999", territory_type: "aom" }), uuid: row.uuid });
    const updated = await repository.find(row.uuid);
    assertEquals(updated?.status, "draft");
    assertEquals(updated?.validated_at, null);
    assertEquals(updated?.operator_ids, [op1]);
  });

  it("un PUT identique garde la campagne validée, un PUT modifié la repasse en brouillon", async () => {
    const { uuid } = await repository.create(
      campaign({ territory_code: "200067888", territory_type: "aom", operator_ids: [op1, op2] }),
      { operator_id: null, territory_id: null },
    );
    await validateFresh(uuid);
    const before = await repository.find(uuid);

    await repository.update({
      ...campaign({ territory_code: "200067888", territory_type: "aom", operator_ids: [op1, op2] }),
      uuid,
    });
    const same = await repository.find(uuid);
    assertEquals(same?.status, "validated");
    assertEquals(same?.validated_at, before?.validated_at);

    await repository.update({
      ...campaign({
        territory_code: "200067888",
        territory_type: "aom",
        operator_ids: [op1, op2],
        budget_incitations: 1,
      }),
      uuid,
    });
    const changed = await repository.find(uuid);
    assertEquals(changed?.status, "draft");
    assertEquals(changed?.validated_at, null);
    await repository.delete(uuid);
  });

  it("refuse de valider une campagne modifiée depuis la lecture, ou absente", async () => {
    const { uuid } = await repository.create(
      campaign({ territory_code: "200067777", territory_type: "aom" }),
      { operator_id: op1, territory_id: null },
    );
    const stale = (await repository.find(uuid))!.updated_at.toISOString();
    await repository.update({
      ...campaign({ territory_code: "200067777", territory_type: "aom", budget_incitations: 2 }),
      uuid,
    });
    const e = await assertRejects(() => repository.validate(uuid, stale, null), ConflictException);
    assertStringIncludes(e.rpcError?.data, "modifiée depuis votre lecture");
    assertEquals((await repository.find(uuid))?.status, "draft");
    await assertRejects(
      () => repository.validate("8a9d2da9-39e3-4db7-be8e-12b4d2179fda", stale, null),
      NotFoundException,
    );
    await repository.delete(uuid);
  });

  it("supprime logiquement et libère le couple territoire + date", async () => {
    const [row] = await repository.list({ operator_id: op1 });
    await repository.delete(row.uuid);
    assertEquals(await repository.find(row.uuid), null);
    await assertRejects(() => repository.delete(row.uuid), NotFoundException);
    await repository.create(
      { ...campaign(), territory_code: row.territory_code, territory_type: row.territory_type },
      { operator_id: op1, territory_id: null },
    );
  });

  describe("territoires", () => {
    let aomGroup: number;
    let customGroup: number;

    beforeAll(async () => {
      const groups = await db.connection.query<{ _id: number }>(sql`
        INSERT INTO territory.territory_group (name) VALUES ('AOM test'), ('Custom test') RETURNING _id
      `);
      [aomGroup, customGroup] = groups.map((g) => g._id);
      await db.connection.query(sql`
        INSERT INTO territory.territory_group_selector (territory_group_id, selector_type, selector_value)
        VALUES (${aomGroup}, 'aom', '200046977'), (${customGroup}, 'epci', '200067999'), (${customGroup}, 'epci', '200069730')
      `);
      await db.connection.query(sql`
        INSERT INTO territory.territory_perimeters (territory_id, version, arr, valid_from)
        VALUES (${customGroup}, 1, ARRAY['69123']::varchar[], '2026-01-01')
      `);
    });

    it("résout un sélecteur unique et un périmètre versionné vers les codes du datalake", async () => {
      assertEquals(await repository.resolveTerritory(aomGroup), {
        territory_type: "aom",
        territory_code: "200046977",
        territory_label: "AOM test",
      });
      assertEquals(await repository.resolveTerritory(customGroup), {
        territory_type: "custom",
        territory_code: String(customGroup),
        territory_label: "Custom test",
      });
      assertEquals(await repository.resolveTerritory(999999), null);
    });

    it("liste les campagnes saisies par le territoire ou portant sur lui", async () => {
      const resolved = await repository.resolveTerritory(aomGroup);
      await repository.create(
        campaign({ ...resolved!, date_debut: "2026-03-01", operator_ids: [op1, op2] }),
        { operator_id: null, territory_id: aomGroup },
      );
      await repository.create(
        campaign({ ...resolved!, date_debut: "2026-06-01" }),
        { operator_id: op1, territory_id: null },
      );
      const rows = await repository.list({ territory: { id: aomGroup, resolved } });
      assertEquals(rows.length, 2);
      assertEquals(rows.filter((r) => r.created_by_territory_id === aomGroup).length, 1);
      assertEquals((await repository.list({ territory: { id: customGroup, resolved: null } })).length, 0);
    });
  });

  describe("limites par auteur", () => {
    const max = LIMITS.campagnesParAuteur;
    let op3: number;
    const author = () => ({ operator_id: op3, territory_id: null });
    const nth = (i: number) => campaign({ territory_code: String(100000 + i), operator_ids: [op3] });

    beforeAll(async () => {
      [{ _id: op3 }] = await db.connection.query<{ _id: number }>(sql`
        INSERT INTO operator.operators (name, siret) VALUES ('Opérateur 3', '33333333300033') RETURNING _id
      `);
      for (let i = 0; i < max; i++) await repository.create(nth(i), author());
    });

    it("refuse la campagne au-delà du quota, une suppression libère une place", async () => {
      const e = await assertRejects(() => repository.create(nth(max), author()), ConflictException);
      assertStringIncludes(e.rpcError?.data, `${max} campagnes`);
      const [row] = await repository.list({ operator_id: op3, limit: 1 });
      await repository.delete(row.uuid);
      await repository.create(nth(max), author());
    });

    it("n'applique aucun quota à l'équipe RPC", async () => {
      await repository.create(
        campaign({ territory_code: "999999", operator_ids: [op3] }),
        { operator_id: null, territory_id: null },
      );
    });

    it("pagine la liste : ordre stable, limite et décalage", async () => {
      const all = await repository.list({ operator_id: op3, limit: max });
      assertEquals(all.length, max);
      const page = await repository.list({ operator_id: op3, limit: 5, offset: 3 });
      assertEquals(page.map((r) => r.uuid), all.slice(3, 8).map((r) => r.uuid));
      assertEquals((await repository.list({ operator_id: op3, limit: max, offset: max })).length, 1);
    });
  });
});
