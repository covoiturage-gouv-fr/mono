import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "@/lib/test/assert.ts";
import { stub } from "@/lib/test/mock.ts";
import { ConflictException, ForbiddenException, InvalidParamsException } from "@/ilos/common/index.ts";
import { logger } from "@/lib/logger/index.ts";
import type {
  ExternalCampaignRow,
  ExternalCampaignsRepositoryInterfaceResolver,
} from "#/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";
import { CreateExternalCampaignAction } from "./CreateExternalCampaignAction.ts";
import { DeleteExternalCampaignAction } from "./DeleteExternalCampaignAction.ts";
import { PublishExternalCampaignAction } from "./PublishExternalCampaignAction.ts";
import { RejectExternalCampaignAction } from "./RejectExternalCampaignAction.ts";
import { UpdateExternalCampaignAction } from "./UpdateExternalCampaignAction.ts";
import { ValidateExternalCampaignAction } from "./ValidateExternalCampaignAction.ts";

const uuid = "8a9d2da9-39e3-4db7-be8e-12b4d2179fda";
const updated_at = "2026-12-07T10:00:00.123Z";
const body: Record<string, unknown> = {
  territory_type: "epci",
  territory_code: "200000000",
  territory_label: "Libellé du client, ignoré",
  operator_ids: [3],
  uuid,
};
const existing = {
  uuid,
  territory_type: "epci",
  territory_code: "200000000",
  territory_label: "CC Exemple",
  operator_ids: [3],
  created_by_operator_id: 3,
  created_by_territory_id: null,
  status: "validated",
} as unknown as ExternalCampaignRow;

// Dépôt factice : enregistre les appels (nom, arguments).
const fakeRepository = (overrides: Record<string, unknown> = {}) => {
  const calls: [string, ...unknown[]][] = [];
  const record = (name: string, result: unknown = undefined) => (...args: unknown[]) => {
    calls.push([name, ...args]);
    return Promise.resolve(result);
  };
  const repository = {
    find: record("find", existing),
    create: record("create", { uuid }),
    update: record("update", { status: "draft" }),
    delete: record("delete"),
    validate: record("validate"),
    reject: record("reject"),
    publish: record("publish"),
    territoryLabel: record("territoryLabel", "CC Exemple"),
    unknownOperatorIds: record("unknownOperatorIds", []),
    resolveTerritory: record("resolveTerritory", {
      territory_type: "custom",
      territory_code: "7",
      territory_label: "T7",
    }),
    ...overrides,
  } as unknown as ExternalCampaignsRepositoryInterfaceResolver;
  return { repository, calls };
};
const as = (role: string, user: object = {}) => ({
  channel: { service: "dashboard" },
  call: {
    user: {
      role,
      permissions: ["create", "update", "delete"].map((a) => `${role.split(".")[0]}.external_campaign.${a}`),
      ...user,
    },
  },
});
const operator = as("operator.admin", { _id: 9, operator_id: 3 });
const apiKey = as("operator.application", { operator_id: 3 });
const registry = as("registry.admin", { _id: 1 });
const logged = async (run: () => Promise<unknown>) => {
  const lines: string[] = [];
  using _ = stub(logger, "info", ((line: string) => void lines.push(line)) as never);
  await run();
  return lines;
};

describe("actions des campagnes déclarées", () => {
  it("création : libellé du référentiel, auteur tracé, un log", async () => {
    const { repository, calls } = fakeRepository();
    const lines = await logged(() =>
      new CreateExternalCampaignAction(repository).handle(body as never, operator as never)
    );
    const create = calls.find((c) => c[0] === "create")!;
    assert.deepStrictEqual((create[1] as { territory_label: string }).territory_label, "CC Exemple");
    assert.deepStrictEqual(create[2], { user_id: 9, operator_id: 3, territory_id: null });
    assert.deepStrictEqual(lines.length, 1);
    assert.deepStrictEqual(lines[0].includes("action=create user_id=9 operator_id=3"), true);
    assert.deepStrictEqual(lines[0].includes("Libellé"), false);
  });

  it("création par clé d'API : pas d'utilisateur, l'opérateur est tracé", async () => {
    const { repository, calls } = fakeRepository();
    await logged(() => new CreateExternalCampaignAction(repository).handle(body as never, apiKey as never));
    assert.deepStrictEqual(calls.find((c) => c[0] === "create")![2], {
      user_id: null,
      operator_id: 3,
      territory_id: null,
    });
  });

  it("création : code inconnu ou opérateur inconnu = 400 avant écriture", async () => {
    const unknownCode = fakeRepository({ territoryLabel: () => Promise.resolve(null) });
    await assertRejects(
      () => new CreateExternalCampaignAction(unknownCode.repository).handle(body as never, operator as never),
      InvalidParamsException,
    );
    const unknownOperator = fakeRepository({ unknownOperatorIds: () => Promise.resolve([3]) });
    await assertRejects(
      () => new CreateExternalCampaignAction(unknownOperator.repository).handle(body as never, operator as never),
      InvalidParamsException,
    );
    assert.deepStrictEqual([...unknownCode.calls, ...unknownOperator.calls].some((c) => c[0] === "create"), false);
  });

  it("création par l'équipe RPC : auteur sans périmètre, territoire simulé résolu côté serveur", async () => {
    const { repository, calls } = fakeRepository();
    await logged(() =>
      new CreateExternalCampaignAction(repository).handle({ ...body, territory_id: 7 } as never, registry as never)
    );
    const create = calls.find((c) => c[0] === "create")!;
    assert.deepStrictEqual(create[2], { user_id: 1, operator_id: null, territory_id: null });
    assert.deepStrictEqual((create[1] as { territory_label: string }).territory_label, "T7");
    assert.deepStrictEqual(calls.some((c) => c[0] === "territoryLabel"), false);
  });

  it("modification : territoire inchangé = libellé conservé, sans requête référentiel", async () => {
    const { repository, calls } = fakeRepository();
    const lines = await logged(() =>
      new UpdateExternalCampaignAction(repository).handle(body as never, operator as never)
    );
    const update = calls.find((c) => c[0] === "update")!;
    assert.deepStrictEqual((update[1] as { territory_label: string }).territory_label, "CC Exemple");
    assert.deepStrictEqual(update[3], false);
    assert.deepStrictEqual(calls.some((c) => c[0] === "territoryLabel"), false);
    assert.deepStrictEqual(lines[0].includes("action=update"), true);
    assert.deepStrictEqual(lines[0].includes("status_before=validated status_after=draft"), true);
  });

  it("modification : territoire changé = vérifié au référentiel ; opérateur déjà listé non revérifié", async () => {
    const { repository, calls } = fakeRepository();
    await logged(() =>
      new UpdateExternalCampaignAction(repository).handle(
        { ...body, territory_code: "200000001" } as never,
        operator as never,
      )
    );
    assert.deepStrictEqual(calls.find((c) => c[0] === "territoryLabel")!.slice(1), ["epci", "200000001"]);
    assert.deepStrictEqual(calls.find((c) => c[0] === "unknownOperatorIds")?.[1], undefined);
  });

  it("modification et suppression d'une campagne publiée : 409 pour l'auteur, permis à l'équipe RPC", async () => {
    const published = fakeRepository({ find: () => Promise.resolve({ ...existing, status: "published" }) });
    await assertRejects(
      () => new UpdateExternalCampaignAction(published.repository).handle(body as never, operator as never),
      ConflictException,
    );
    await assertRejects(
      () => new DeleteExternalCampaignAction(published.repository).handle({ uuid }, apiKey as never),
      ConflictException,
    );
    await logged(() => new UpdateExternalCampaignAction(published.repository).handle(body as never, registry as never));
    await logged(() => new DeleteExternalCampaignAction(published.repository).handle({ uuid }, registry as never));
    assert.deepStrictEqual(published.calls.find((c) => c[0] === "update")![3], true);
    assert.deepStrictEqual(published.calls.find((c) => c[0] === "delete")![3], true);
  });

  it("modification d'une campagne d'un autre : 403", async () => {
    const other = fakeRepository({ find: () => Promise.resolve({ ...existing, created_by_operator_id: 5 }) });
    await assertRejects(
      () => new UpdateExternalCampaignAction(other.repository).handle(body as never, operator as never),
      ForbiddenException,
    );
  });

  it("suppression : l'acteur est transmis, un log", async () => {
    const { repository, calls } = fakeRepository();
    const lines = await logged(() => new DeleteExternalCampaignAction(repository).handle({ uuid }, operator as never));
    assert.deepStrictEqual(calls.find((c) => c[0] === "delete")!.slice(1), [uuid, {
      user_id: 9,
      operator_id: 3,
      territory_id: null,
    }, false]);
    assert.deepStrictEqual(lines[0].includes("action=delete") && lines[0].includes("status_after=deleted"), true);
  });

  it("validation, refus, publication : utilisateur RPC transmis, verrou optimiste, un log, motif absent du log", async () => {
    const { repository, calls } = fakeRepository();
    const lines = await logged(async () => {
      await new ValidateExternalCampaignAction(repository).handle({ uuid, updated_at }, registry as never);
      await new RejectExternalCampaignAction(repository).handle(
        { uuid, updated_at, rejection_reason: "Doublon secret" },
        registry as never,
      );
      await new PublishExternalCampaignAction(repository).handle({ uuid, updated_at }, registry as never);
    });
    assert.deepStrictEqual(calls.filter((c) => ["validate", "reject", "publish"].includes(c[0])), [
      ["validate", uuid, updated_at, 1],
      ["reject", uuid, updated_at, "Doublon secret", 1],
      ["publish", uuid, updated_at, 1],
    ]);
    assert.deepStrictEqual(lines.map((l) => l.match(/action=(\w+)/)![1]), ["validate", "reject", "publish"]);
    assert.deepStrictEqual(lines.some((l) => l.includes("Doublon")), false);
  });
});
