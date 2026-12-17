import { type ChannelCredentials, type Client, credentials, loadPackageDefinition } from "@grpc/grpc-js";
import { loadSync } from "@grpc/proto-loader";
import { fileURLToPath } from "node:url";
import type { Dex } from "./generated/api.ts";

const definition = loadPackageDefinition(
  loadSync(fileURLToPath(new URL("./protofiles/api.proto", import.meta.url))),
);

export type DexClientConfig = {
  hostname: string;
  port: number;
  credentials?: ChannelCredentials;
};

export type DexGrpcClient = Dex & { close(): void };

export function getDexClient(config: DexClientConfig): DexGrpcClient {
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
