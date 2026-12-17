/**
 * Test the CreateActionV3 classes with proper payloads
 * Middlewares:
 * Middlewares, dans l'ordre :
 * - permission
 * - timezone
 * - garde de périmètre
 * - copyFromContext(operator_id, territory_id)
 * - castToArray
 * - payload validation (convertit start_at / end_at en Date)
 * - bornes de début (validateDate)
 * L'auteur (created_by) vient de la session ; la borne de fin est contrôlée dans le handler.
 *
 * Features:
 * - recipients
 * - creator as recipient
 * - store: check response
 * - store: check existence in DB
 */
import assert from "node:assert/strict";
import { after, before, beforeEach, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import {
  type ContextType,
  ForbiddenException,
  InvalidParamsException,
  TooManyRequestsException,
} from "#/ilos/common/index.ts";
import { DenoPostgresConnection, LegacyPostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { set } from "#/lib/object/index.ts";
import sql from "#/lib/pg/sql.ts";
import { type User, users } from "#/pdc/providers/migration/seeds/users.ts";
import {
  type AJVParamsInterface,
  assertHandler,
  type DenoDbContext,
  type KernelContext,
  makeDenoDbBeforeAfter,
  makeKernelBeforeAfter,
} from "#/pdc/providers/test/index.ts";
import { ExportServiceProvider as ExportSP } from "#/pdc/services/export/ExportServiceProvider.ts";
import { Export, ExportStatus, ExportTarget } from "#/pdc/services/export/models/Export.ts";
import { ExportParams } from "#/pdc/services/export/models/ExportParams.ts";
import { PerimeterRepositoryProvider } from "#/pdc/services/territory/providers/PerimeterRepositoryProvider.ts";
import { maxActivePerUser } from "../config/export.ts";
import { handlerConfig, type ParamsInterface, type ResultInterface } from "../contracts/create.contract.ts";

const { before: kernelBefore, after: kernelAfter } = makeKernelBeforeAfter(ExportSP);
const { before: denoDbBefore, after: denoDbAfter } = makeDenoDbBeforeAfter();

/**
 * Simple Export fetcher to get all records and cast their values
 */
type FullExport = Export;
function fetcher(db: DenoDbContext) {
  return async (): Promise<FullExport[]> => {
    const rows = await db.connection.query<ReturnType<typeof Export.toJSON>>(sql`
      SELECT *
      FROM export.exports
      ORDER BY _id ASC
    `);

    return rows.length ? rows.map((r) => ({ ...r, params: ExportParams.fromJSON(r.params) })) : [];
  };
}

describe("CreateAction V3", () => {
  // ---------------------------------------------------------------------------
  // SETUP
  // ---------------------------------------------------------------------------

  let db: DenoDbContext;
  let kc: KernelContext;
  let fetchExports: () => Promise<FullExport[]>;

  const defaultContext: ContextType = {
    call: { user: { _id: 1, permissions: ["common.export.create"] } },
    channel: { service: "proxy" },
  };

  // Période relative : les bornes de l'export (2 ans en arrière, 5 jours avant aujourd'hui) glissent avec la date.
  const day = 24 * 60 * 60 * 1000;
  const start_at = new Date(Date.now() - 30 * day).toISOString();
  const end_at = new Date(Date.now() - 20 * day).toISOString();

  type UserWithId = User & { _id: number };
  const adminUser: UserWithId = { _id: 1, ...users[0] };
  const maxiCovoitAdmin: UserWithId = { _id: 4, ...users[3] };

  /**
   * - boot up postgresql connection
   * - create the kernel
   * - stop the existing kernel connection to replace it with the test one
   * - setup the db macro with the connection
   */
  before(async () => {
    // Native Deno connection
    db = await denoDbBefore();
    kc = await kernelBefore();
    await kc.kernel.getContainer().get(DenoPostgresConnection).down();
    kc.kernel
      .getContainer()
      .rebind(DenoPostgresConnection)
      .toConstantValue(db.connection);

    // @deprecated
    // replace the legacy connection with the test one for non-migrated repositories
    const { connectionString } = db.connection;
    await kc.kernel.getContainer().get(LegacyPostgresConnection).down();
    kc.kernel
      .getContainer()
      .rebind(LegacyPostgresConnection)
      .toConstantValue(new LegacyPostgresConnection({ connectionString }));

    fetchExports = fetcher(db);
  });

  // Chaque cas part sans export actif : la borne par utilisateur ne joue que dans son propre test.
  beforeEach(async () => {
    await db.connection.query(sql`UPDATE export.exports SET status = 'success'`);
  });

  after(async () => {
    await kernelAfter(kc);
    await denoDbAfter(db);
  });

  // ---------------------------------------------------------------------------
  // TESTS
  // ---------------------------------------------------------------------------

  it("should create an export for admin", async () => {
    const params: AJVParamsInterface<ParamsInterface, "start_at" | "end_at"> = {
      tz: "Europe/Paris",
      start_at,
      end_at,
    };

    // UUID is omitted as we have no way to predict it
    const expected: Omit<ResultInterface, "uuid"> = {
      // uuid: "uuid",
      target: ExportTarget.TERRITORY,
      status: ExportStatus.PENDING,
      start_at: new Date(start_at),
      end_at: new Date(end_at),
    };

    await assertHandler(
      kc,
      defaultContext,
      handlerConfig,
      params,
      async (response: ResultInterface) => {
        // assert the response
        const { uuid: _uuid, ...actual } = response;
        assert.deepStrictEqual(actual, expected);

        // assert the database record
        const last = (await fetchExports()).pop();
        assert.deepStrictEqual(last?.target, ExportTarget.TERRITORY);
        assert.deepStrictEqual(last?.status, ExportStatus.PENDING);
        assert.deepStrictEqual(last?.params.get().start_at, new Date(start_at));
        assert.deepStrictEqual(last?.error, null);
        assert.deepStrictEqual(last?.created_by, adminUser._id);
      },
    );
  });

  it("should create a super-admin export for a territory", async () => {
    const params: AJVParamsInterface<
      ParamsInterface,
      "start_at" | "end_at"
    > = {
      tz: "Europe/Paris",
      start_at,
      end_at,
    };

    // TODO fix by inejcting all operator_id

    await assertHandler(
      kc,
      defaultContext,
      handlerConfig,
      params,
      (response: ResultInterface) => {
        assert.deepStrictEqual(response.target, ExportTarget.TERRITORY);
      },
    );
  });

  it("should create a territory export for admin", async () => {
    const params: AJVParamsInterface<ParamsInterface, "start_at" | "end_at"> = {
      tz: "Europe/Paris",
      start_at,
      end_at,
    };

    await assertHandler(
      kc,
      set(defaultContext, "call.user.territory_id", 1),
      handlerConfig,
      params,
      async (response: ResultInterface) => {
        // assert response
        assert.deepStrictEqual(response.target, ExportTarget.TERRITORY);

        // assert database record
        const last = (await fetchExports()).pop();
        assert.deepStrictEqual(last?.target, ExportTarget.TERRITORY);

        // TODO
        // assert territory_id has been injected and wrapped in an array ?

        // TODO: resolve the geo_selector from the territory_id
        //       and inject it in the CreateActionV3
        // assertEquals(last?.params.get().geo_selector, { aom: ["TODO"] });
      },
    );
  });

  it("should resolve a custom territory of the geo_selector to its arr", async () => {
    const custom_id = await new PerimeterRepositoryProvider(db.connection).createTerritory("Custom export", undefined, {
      arr: ["91471", "91477"],
      valid_from: new Date("2023-01-01T00:00:00Z"),
      valid_to: null,
    });

    const params: AJVParamsInterface<ParamsInterface, "start_at" | "end_at"> = {
      tz: "Europe/Paris",
      start_at,
      end_at,
      geo_selector: { com: ["75056"], custom: [String(custom_id)] },
    };

    // `set()` des tests précédents mute defaultContext (territory_id) : contexte admin propre
    const adminContext: ContextType = {
      call: { user: { _id: 1, permissions: ["common.export.create"] } },
      channel: { service: "proxy" },
    };

    await assertHandler(kc, adminContext, handlerConfig, params, async () => {
      const last = (await fetchExports()).pop();
      assert.deepStrictEqual(last?.params.get().geo_selector, { com: ["75056"], arr: ["91471", "91477"] });
      assert.deepStrictEqual(last?.params.get().display_selector, { com: ["75056"], custom: [String(custom_id)] });
    });
  });

  it("should create an operator export as operator", async () => {
    const params: AJVParamsInterface<ParamsInterface, "start_at" | "end_at"> = {
      tz: "Europe/Paris",
      start_at,
      end_at,
    };

    await assertHandler(
      kc,
      set(defaultContext, "call.user.operator_id", 1),
      handlerConfig,
      params,
      async (response: ResultInterface) => {
        // assert response
        assert.deepStrictEqual(response.target, ExportTarget.OPERATOR);

        // assert database record
        const last = (await fetchExports()).pop();
        assert.deepStrictEqual(last?.target, ExportTarget.OPERATOR);

        // assert that operator_id has been replaced by the operator's id
        // from the context (2).
        assert.deepStrictEqual(last?.params.get().operator_id, [1]);
      },
    );
  });

  it("should refuse a period outside the allowed bounds", async () => {
    const call = (params: { start_at: string; end_at: string }) =>
      kc.kernel.call(`${handlerConfig.service}:${handlerConfig.method}`, { tz: "Europe/Paris", ...params }, {
        call: { user: { _id: 1, permissions: ["common.export.create"] } },
        channel: { service: "proxy" },
      });

    const tooOld = new Date(Date.now() - 3 * 365 * day).toISOString();
    const tooRecent = new Date(Date.now() - day).toISOString();
    await assertRejects(() => call({ start_at: tooOld, end_at }), InvalidParamsException);
    await assertRejects(() => call({ start_at, end_at: tooRecent }), InvalidParamsException);
    await assertRejects(() => call({ start_at: end_at, end_at: start_at }), InvalidParamsException);
  });

  it("should refuse an export without user session", async () => {
    await assertRejects(
      () =>
        kc.kernel.call(`${handlerConfig.service}:${handlerConfig.method}`, { tz: "Europe/Paris", start_at, end_at }, {
          call: { user: { role: "operator.application", operator_id: 1, permissions: ["common.export.create"] } },
          channel: { service: "proxy" },
        }),
      ForbiddenException,
    );
  });

  it("should refuse an export beyond the active exports limit of the user", async () => {
    const context: ContextType = {
      call: { user: { _id: 1, permissions: ["common.export.create"] } },
      channel: { service: "proxy" },
    };
    const params: AJVParamsInterface<ParamsInterface, "start_at" | "end_at"> = {
      tz: "Europe/Paris",
      start_at,
      end_at,
    };
    const call = () => kc.kernel.call(`${handlerConfig.service}:${handlerConfig.method}`, { ...params }, context);

    for (let i = 0; i < maxActivePerUser; i++) await call();
    await assertRejects(call, TooManyRequestsException);

    // un autre utilisateur n'est pas concerné
    await kc.kernel.call(
      `${handlerConfig.service}:${handlerConfig.method}`,
      { ...params },
      { ...context, call: { user: { _id: maxiCovoitAdmin._id, permissions: ["common.export.create"] } } },
    );
  });
});
