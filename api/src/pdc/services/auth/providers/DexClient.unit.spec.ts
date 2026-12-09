import { assertEquals, assertRejects } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { ConflictException } from "@/ilos/common/index.ts";
import { DexClient, MAX_KEYS_PER_OPERATOR } from "./DexClient.ts";
import { ConfigStore } from "@/ilos/core/extensions/Config.ts";

function setup(passwords: { email: string; username: string }[], failDelete = false, failExpire = false) {
  const calls: string[] = [];
  const grpc = {
    ListPasswords: async () => ({ passwords }),
    CreatePassword: async ({ password }: { password: { email: string } }) => {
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
  class TestDexClient extends DexClient {
    // deno-lint-ignore no-explicit-any
    protected override async getClient(): Promise<any> {
      return grpc;
    }
  }
  // deno-lint-ignore no-explicit-any
  return { calls, client: new TestDexClient({} as any, revoked as any) };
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
    assertEquals(calls, ["revoke:k2", "delete:k2", "expire:k2"]);
  });

  it("deletes every key of an operator, and only those", async () => {
    const { calls, client } = setup(passwords);
    await client.deleteAllByOperator(7);
    assertEquals(calls, ["revoke:k1,k2", "delete:k1", "expire:k1", "delete:k2", "expire:k2"]);
  });

  it("keeps a permanent revocation when Dex fails", async () => {
    const { calls, client } = setup(passwords, true);
    await assertRejects(() => client.deleteAllByOperator(7), Error, "dex down");
    assertEquals(calls, ["revoke:k1,k2"]);
  });

  it("goes on when the mark cannot be expired once the key is gone", async () => {
    const { calls, client } = setup(passwords, false, true);
    await client.deleteAllByOperator(7);
    assertEquals(calls, ["revoke:k1,k2", "delete:k1", "delete:k2"]);
  });
});

describe("DexClient: clés par opérateur", () => {
  const keys = (n: number, operator = 7) =>
    Array.from({ length: n }, (_, i) => ({ email: `k${operator}-${i}`, username: `operator.application:${operator}` }));

  it("crée une clé sous la borne", async () => {
    const { calls, client } = setup([...keys(MAX_KEYS_PER_OPERATOR - 1), ...keys(5, 8)]);
    await client.createForOperator(7);
    assertEquals(calls, ["create:36"]);
  });

  it("refuse une clé de plus une fois la borne atteinte", async () => {
    const { calls, client } = setup(keys(MAX_KEYS_PER_OPERATOR));
    await assertRejects(() => client.createForOperator(7), ConflictException);
    assertEquals(calls, []);
  });

  it("ne compte que les clés de l'opérateur", async () => {
    const { calls, client } = setup(keys(MAX_KEYS_PER_OPERATOR, 8));
    await client.createForOperator(7);
    assertEquals(calls.length, 1);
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
    const client = await new ExposedDexClient(config, {} as any).client();
    client.close();
  });
});
