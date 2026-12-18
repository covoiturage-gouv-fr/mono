import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects, assertStringIncludes } from "#/lib/test/assert.ts";
import { stub } from "#/lib/test/mock.ts";
import { logger } from "#/lib/logger/index.ts";
import { ConflictException, ServiceUnavailableException } from "#/ilos/common/index.ts";
import { DexClient, MAX_KEYS_PER_OPERATOR } from "./DexClient.ts";
import { ConfigStore } from "#/ilos/core/extensions/Config.ts";
import { setEnv } from "#/lib/env/index.ts";

function setup(
  passwords: { email: string; username: string }[],
  failDelete = false,
  failExpire = false,
  failMeta = false,
  failCreate = false,
) {
  const calls: string[] = [];
  const grpc = {
    ListPasswords: async () => ({ passwords }),
    CreatePassword: async ({ password }: { password: { email: string } }) => {
      if (failCreate) throw new Error("dex down");
      calls.push(`create:${password.email.length}`);
    },
    DeletePassword: async ({ email }: { email: string }) => {
      if (failDelete) throw new Error("dex down");
      calls.push(`delete:${email}`);
    },
  };
  const revoked = {
    revoke: async (ids: string[]) => {
      calls.push(`revoke:${ids.join(",")}`);
    },
    expire: async (ids: string[]) => {
      if (failExpire) throw new Error("redis down");
      calls.push(`expire:${ids.join(",")}`);
    },
  };
  const credentials = {
    create: async (c: { token_id: string }) => {
      calls.push(`meta-create:${c.token_id.length === 36 ? "uuid" : c.token_id}`);
    },
    delete: async (ids: string[]) => {
      if (failMeta) throw new Error("pg down");
      calls.push(`meta-delete:${ids.join(",")}`);
    },
  };
  class TestDexClient extends DexClient {
    // deno-lint-ignore no-explicit-any
    protected override async getClient(): Promise<any> {
      return grpc;
    }
  }
  // deno-lint-ignore no-explicit-any
  return { calls, client: new TestDexClient({} as any, revoked as any, credentials as any) };
}

const audit = { actor: { user_id: 9, role: "operator.admin" }, reason: "user" as const };

// Capture les lignes d'audit "[credentials] event", tous niveaux confondus
async function auditLines(fn: () => Promise<unknown>): Promise<string[]> {
  const lines: string[] = [];
  const push = ((line: string) => void (line.startsWith("[credentials] event") && lines.push(line))) as never;
  using _info = stub(logger, "info", push);
  using _warn = stub(logger, "warn", push);
  using _error = stub(logger, "error", push);
  await fn().catch(() => {});
  return lines;
}

const passwords = [
  { email: "k1", username: "operator.application:7" },
  { email: "k2", username: "operator.application:7" },
  { email: "k3", username: "operator.application:8" },
];

describe("DexClient", () => {
  it("revokes a key before deleting it, expires the mark after", async () => {
    const { calls, client } = setup(passwords);
    await client.deleteByOperator(7, "k2", audit);
    assert.deepStrictEqual(calls, ["revoke:k2", "delete:k2", "meta-delete:k2", "expire:k2"]);
  });

  it("deletes every key of an operator, and only those", async () => {
    const { calls, client } = setup(passwords);
    await client.deleteAllByOperator(7, audit);
    assert.deepStrictEqual(calls, [
      "revoke:k1,k2",
      "delete:k1",
      "meta-delete:k1",
      "expire:k1",
      "delete:k2",
      "meta-delete:k2",
      "expire:k2",
    ]);
  });

  it("keeps a permanent revocation when Dex fails", async () => {
    const { calls, client } = setup(passwords, true);
    await assertRejects(() => client.deleteAllByOperator(7, audit), Error, "dex down");
    assert.deepStrictEqual(calls, ["revoke:k1,k2"]);
  });

  it("goes on when the metadata row cannot be deleted", async () => {
    const { calls, client } = setup(passwords, false, false, true);
    await client.deleteByOperator(7, "k2", audit);
    assert.deepStrictEqual(calls, ["revoke:k2", "delete:k2", "expire:k2"]);
  });

  it("stores the metadata row before creating the key in Dex", async () => {
    const { calls, client } = setup(passwords);
    await client.createForOperator(7, { label: "Prod", created_by: 1 });
    assert.deepStrictEqual(calls, ["meta-create:uuid", "create:36"]);
  });

  it("removes the metadata row and rethrows when Dex creation fails", async () => {
    const { calls, client } = setup(passwords, false, false, false, true);
    await assertRejects(() => client.createForOperator(7), Error, "dex down");
    assert.deepStrictEqual(calls.length, 2);
    assert.deepStrictEqual(calls[0], "meta-create:uuid");
    assert.deepStrictEqual(calls[1].startsWith("meta-delete:"), true);
  });

  it("merges stored metadata into the key list", async () => {
    const { client } = setup(passwords);
    // deno-lint-ignore no-explicit-any
    (client as any).credentials.findByTokenIds = async () =>
      new Map([["k1", {
        label: "Prod",
        created_at: new Date("2026-12-01T10:00:00Z"),
        last_used_at: null,
        created_by_firstname: "Ada",
        created_by_lastname: "Lovelace",
      }]]);

    const [k1, k2] = await client.readWithMeta(7);

    assert.deepStrictEqual(k1.label, "Prod");
    assert.deepStrictEqual(k1.created_at, "2026-12-01T10:00:00.000Z");
    assert.deepStrictEqual(k1.last_used_at, null);
    assert.deepStrictEqual(k1.created_by, { firstname: "Ada", lastname: "Lovelace", rpc_team: false });
    assert.deepStrictEqual([k2.label, k2.created_at, k2.created_by], [null, null, null]);
  });

  it("masque le nom d'un créateur du registre et signale l'équipe RPC", async () => {
    const { client } = setup(passwords);
    // deno-lint-ignore no-explicit-any
    (client as any).credentials.findByTokenIds = async () =>
      new Map([["k1", {
        label: null,
        created_at: new Date("2026-12-01T10:00:00Z"),
        last_used_at: null,
        created_by_firstname: "Grace",
        created_by_lastname: "Hopper",
        created_by_role: "registry.admin",
      }]]);

    const [k1] = await client.readWithMeta(7);

    assert.deepStrictEqual(k1.created_by, { firstname: null, lastname: null, rpc_team: true });
  });

  it("goes on when the mark cannot be expired once the key is gone", async () => {
    const { calls, client } = setup(passwords, false, true);
    await client.deleteAllByOperator(7, audit);
    assert.deepStrictEqual(calls, ["revoke:k1,k2", "delete:k1", "meta-delete:k1", "delete:k2", "meta-delete:k2"]);
  });
});

describe("DexClient: clés par opérateur", () => {
  const keys = (n: number, operator = 7) =>
    Array.from({ length: n }, (_, i) => ({ email: `k${operator}-${i}`, username: `operator.application:${operator}` }));

  it("crée une clé sous la borne", async () => {
    const { calls, client } = setup([...keys(MAX_KEYS_PER_OPERATOR - 1), ...keys(5, 8)]);
    await client.createForOperator(7);
    assert.deepStrictEqual(calls, ["meta-create:uuid", "create:36"]);
  });

  it("refuse une clé de plus une fois la borne atteinte", async () => {
    const { calls, client } = setup(keys(MAX_KEYS_PER_OPERATOR));
    await assertRejects(() => client.createForOperator(7), ConflictException);
    assert.deepStrictEqual(calls, []);
  });

  it("ne compte que les clés de l'opérateur", async () => {
    const { calls, client } = setup(keys(MAX_KEYS_PER_OPERATOR, 8));
    await client.createForOperator(7);
    assert.deepStrictEqual(calls.length, 2);
  });
});

describe("DexClient: journal d'audit", () => {
  it("journalise une création réussie sans le libellé ni la clé entière", async () => {
    const { client } = setup(passwords);
    let access_key = "";
    const lines = await auditLines(async () => {
      ({ access_key } = await client.createForOperator(7, { label: "Secret label", created_by: 9 }, audit.actor));
    });
    assert.deepStrictEqual(lines, [
      `[credentials] event action=create outcome=success operator_id=7 key=${
        access_key.slice(0, 8)
      } user_id=9 role=operator.admin`,
    ]);
    assert.deepStrictEqual(lines.join().includes("Secret"), false);
    assert.deepStrictEqual(lines.join().includes(access_key), false);
  });

  it("journalise le refus du plafond sans clé", async () => {
    const full = Array.from({ length: MAX_KEYS_PER_OPERATOR }, (_, i) => ({
      email: `k${i}`,
      username: "operator.application:7",
    }));
    const { client } = setup(full);
    const lines = await auditLines(() => client.createForOperator(7, { label: null, created_by: 9 }, audit.actor));
    assert.deepStrictEqual(lines, [
      "[credentials] event action=create outcome=failure operator_id=7 user_id=9 role=operator.admin error=ConflictException:-32509",
    ]);
  });

  it("journalise l'échec de Dex à la création avec la clé", async () => {
    const { client } = setup(passwords, false, false, false, true);
    const lines = await auditLines(() => client.createForOperator(7, { label: null, created_by: 9 }, audit.actor));
    assert.deepStrictEqual(lines.length, 1);
    assert.match(
      lines[0],
      /^\[credentials\] event action=create outcome=failure operator_id=7 key=[0-9a-f]{8} user_id=9 role=operator\.admin error=Error$/,
    );
  });

  it("journalise l'échec de la ligne de métadonnées à la création", async () => {
    const { client } = setup(passwords);
    // deno-lint-ignore no-explicit-any
    (client as any).credentials.create = async () => {
      throw new Error("pg down");
    };
    const lines = await auditLines(() => client.createForOperator(7, { label: null, created_by: 9 }, audit.actor));
    assert.deepStrictEqual(lines.length, 1);
    assertStringIncludes(lines[0], "outcome=failure");
  });

  it("journalise chaque suppression réussie avec son motif", async () => {
    const { client } = setup(passwords);
    const lines = await auditLines(() =>
      client.deleteAllByOperator(7, { actor: { role: "registry.admin" }, reason: "operator_deleted" })
    );
    assert.deepStrictEqual(lines, [
      "[credentials] event action=delete outcome=success operator_id=7 key=k1 role=registry.admin reason=operator_deleted",
      "[credentials] event action=delete outcome=success operator_id=7 key=k2 role=registry.admin reason=operator_deleted",
    ]);
  });

  it("journalise une suppression par l'utilisateur", async () => {
    const { client } = setup(passwords);
    const lines = await auditLines(() => client.deleteByOperator(7, "k2", audit));
    assert.deepStrictEqual(lines, [
      "[credentials] event action=delete outcome=success operator_id=7 key=k2 user_id=9 role=operator.admin reason=user",
    ]);
  });

  it("journalise l'échec de Dex à la suppression avec le nombre de clés restantes", async () => {
    const { client } = setup(passwords, true);
    const lines = await auditLines(() => client.deleteAllByOperator(7, audit));
    assert.deepStrictEqual(lines, [
      "[credentials] event action=delete outcome=failure operator_id=7 key=k1 user_id=9 role=operator.admin reason=user error=Error remaining=2",
    ]);
  });

  it("journalise une clé inconnue de l'opérateur", async () => {
    const { client } = setup(passwords);
    const lines = await auditLines(() => client.deleteByOperator(7, "k3", audit));
    assert.deepStrictEqual(lines, [
      "[credentials] event action=delete outcome=failure operator_id=7 key=k3 user_id=9 role=operator.admin reason=user error=NotFoundException:-32504",
    ]);
  });
});

describe("DexClient config", () => {
  it("builds the gRPC client when the optional TLS keys are absent", async () => {
    class ExposedDexClient extends DexClient {
      client() {
        return this.getClient();
      }
    }
    const config = new ConfigStore({ dex: { grpc_host: "localhost", grpc_port: 5557 } });
    // deno-lint-ignore no-explicit-any
    const client = await new ExposedDexClient(config, {} as any, {} as any).client();
    client.close();
  });

  it("init fails fast on an unreadable TLS file", async () => {
    const config = new ConfigStore({
      dex: { grpc_host: "localhost", grpc_port: 5557, grpc_tls: true, grpc_ca_path: "/nonexistent/ca.pem" },
    });
    // deno-lint-ignore no-explicit-any
    await assertRejects(() => new DexClient(config, {} as any, {} as any).init(), Error, "DEX_GRPC_CA_PATH");
  });

  it("sans hôte gRPC (shadow) : init passe, l'appel répond 503", async () => {
    setEnv("APP_ENV", "shadow");
    try {
      const config = new ConfigStore({ dex: { grpc_host: "", grpc_port: 5557 } });
      // deno-lint-ignore no-explicit-any
      const client = new DexClient(config, {} as any, {} as any);
      await client.init();
      await assertRejects(() => client.readByOperator(1), ServiceUnavailableException);
    } finally {
      setEnv("APP_ENV");
    }
  });

  it("hôte gRPC vide hors shadow : échec au démarrage", async () => {
    const config = new ConfigStore({ dex: { grpc_host: "", grpc_port: 5557 } });
    // deno-lint-ignore no-explicit-any
    await assertRejects(() => new DexClient(config, {} as any, {} as any).init(), ServiceUnavailableException);
  });
});
