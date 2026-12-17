import type { ChannelCredentials } from "@grpc/grpc-js";
import { Buffer } from "node:buffer";
import { readFileSync } from "node:fs";

export type DexTlsConfig = {
  tls?: boolean;
  ca?: string;
  ca_path?: string;
  cert?: string;
  cert_path?: string;
  key?: string;
  key_path?: string;
};

export type DexCredentialsSpec =
  | { tls: false }
  | { tls: true; ca?: Buffer; cert?: Buffer; key?: Buffer };

function pem(name: string, inline?: string, path?: string): Buffer | undefined {
  if (path) {
    let content: Buffer;
    try {
      content = readFileSync(path);
    } catch (e) {
      throw new Error(`[dex] cannot read ${name}_PATH ${path}: ${(e as Error).name}`);
    }
    if (content.length === 0) throw new Error(`[dex] ${name}_PATH ${path} is empty`);
    return Buffer.from(content);
  }
  return inline ? Buffer.from(inline) : undefined;
}

export function dexCredentialsSpec(config: DexTlsConfig): DexCredentialsSpec {
  if (!config.tls) return { tls: false };

  const ca = pem("DEX_GRPC_CA", config.ca, config.ca_path);
  const cert = pem("DEX_GRPC_CERT", config.cert, config.cert_path);
  const key = pem("DEX_GRPC_KEY", config.key, config.key_path);
  if (!cert !== !key) throw new Error("[dex] DEX_GRPC_CERT and DEX_GRPC_KEY must be set together");

  return { tls: true, ca, cert, key };
}

// No CA set: grpc-js falls back to the system roots
// gRPC is loaded here, on first use: only the API-key admin operations need it
export async function dexCredentials(config: DexTlsConfig): Promise<ChannelCredentials> {
  const spec = dexCredentialsSpec(config);
  const { credentials } = await import("@grpc/grpc-js");
  return spec.tls ? credentials.createSsl(spec.ca, spec.key, spec.cert) : credentials.createInsecure();
}
