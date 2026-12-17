import type { ChannelCredentials, Client } from "@grpc/grpc-js";
import { fileURLToPath } from "node:url";
import type { Dex } from "./generated/api.ts";

export type DexClientConfig = {
  hostname: string;
  port: number;
  credentials?: ChannelCredentials;
};

export type DexGrpcClient = Dex & { close(): void };

// gRPC and the proto definition are loaded on first call, not at import
export async function getDexClient(config: DexClientConfig): Promise<DexGrpcClient> {
  const { credentials, loadPackageDefinition } = await import("@grpc/grpc-js");
  const { loadSync } = await import("@grpc/proto-loader");
  const definition = loadPackageDefinition(
    loadSync(fileURLToPath(new URL("./protofiles/api.proto", import.meta.url))),
  );
  // deno-lint-ignore no-explicit-any
  const Service = (definition.api as any).Dex as typeof Client & { service: Record<string, unknown> };
  const client = new Service(
    `${config.hostname}:${config.port}`,
    config.credentials ?? credentials.createInsecure(),
  );

  const promisified: Record<string, unknown> = { close: () => client.close() };
  for (const name of Object.keys(Service.service)) {
    // deno-lint-ignore no-explicit-any
    const call = (client as any)[name].bind(client);
    promisified[name] = (request: unknown) =>
      new Promise((resolve, reject) =>
        call(request, (err: Error | null, res: unknown) => err ? reject(err) : resolve(res))
      );
  }
  return promisified as unknown as DexGrpcClient;
}
