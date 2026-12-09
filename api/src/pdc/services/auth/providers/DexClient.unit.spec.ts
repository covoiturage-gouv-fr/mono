import { assertEquals, assertRejects } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { ConflictException } from "@/ilos/common/index.ts";
import { DexClient, MAX_KEYS_PER_OPERATOR } from "./DexClient.ts";
import { ConfigStore } from "@/ilos/core/extensions/Config.ts";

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

const passwords = [
  { email: "k1", username: "operator.application:7" },
  { email: "k2", username: "operator.application:7" },
  { email: "k3", username: "operator.application:8" },
];

describe("DexClient", () => {
  it("revokes a key before deleting it, expires the mark after", async () => {
    const { calls, client } = setup(passwords);
    await client.deleteByOperator(7, "k2");
    assertEquals(calls, ["revoke:k2", "delete:k2", "meta-delete:k2", "expire:k2"]);
  });

  it("deletes every key of an operator, and only those", async () => {
    const { calls, client } = setup(passwords);
    await client.deleteAllByOperator(7);
    assertEquals(calls, [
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
    await assertRejects(() => client.deleteAllByOperator(7), Error, "dex down");
    assertEquals(calls, ["revoke:k1,k2"]);
  });

  it("goes on when the metadata row cannot be deleted", async () => {
    const { calls, client } = setup(passwords, false, false, true);
    await client.deleteByOperator(7, "k2");
    assertEquals(calls, ["revoke:k2", "delete:k2", "expire:k2"]);
  });

  it("stores the metadata row before creating the key in Dex", async () => {
    const { calls, client } = setup(passwords);
    await client.createForOperator(7, { label: "Prod", created_by: 1 });
    assertEquals(calls, ["meta-create:uuid", "create:36"]);
  });

  it("removes the metadata row and rethrows when Dex creation fails", async () => {
    const { calls, client } = setup(passwords, false, false, false, true);
    await assertRejects(() => client.createForOperator(7), Error, "dex down");
    assertEquals(calls.length, 2);
    assertEquals(calls[0], "meta-create:uuid");
    assertEquals(calls[1].startsWith("meta-delete:"), true);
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

    assertEquals(k1.label, "Prod");
    assertEquals(k1.created_at, "2026-12-01T10:00:00.000Z");
    assertEquals(k1.last_used_at, null);
    assertEquals(k1.created_by, { firstname: "Ada", lastname: "Lovelace" });
    assertEquals([k2.label, k2.created_at, k2.created_by], [null, null, null]);
  });

  it("goes on when the mark cannot be expired once the key is gone", async () => {
    const { calls, client } = setup(passwords, false, true);
    await client.deleteAllByOperator(7);
    assertEquals(calls, ["revoke:k1,k2", "delete:k1", "meta-delete:k1", "delete:k2", "meta-delete:k2"]);
  });
});

describe("DexClient: clés par opérateur", () => {
  const keys = (n: number, operator = 7) =>
    Array.from({ length: n }, (_, i) => ({ email: `k${operator}-${i}`, username: `operator.application:${operator}` }));

  it("crée une clé sous la borne", async () => {
    const { calls, client } = setup([...keys(MAX_KEYS_PER_OPERATOR - 1), ...keys(5, 8)]);
    await client.createForOperator(7);
    assertEquals(calls, ["meta-create:uuid", "create:36"]);
  });

  it("refuse une clé de plus une fois la borne atteinte", async () => {
    const { calls, client } = setup(keys(MAX_KEYS_PER_OPERATOR));
    await assertRejects(() => client.createForOperator(7), ConflictException);
    assertEquals(calls, []);
  });

  it("ne compte que les clés de l'opérateur", async () => {
    const { calls, client } = setup(keys(MAX_KEYS_PER_OPERATOR, 8));
    await client.createForOperator(7);
    assertEquals(calls.length, 2);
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
});
