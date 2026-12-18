import { env, env_or_default, env_or_false, env_or_int } from "#/lib/env/index.ts";
import { env_or_fail_unless_shadow } from "#/lib/env/hardened.ts";

export const grpc_host = env_or_fail_unless_shadow("DEX_GRPC_HOST");
export const grpc_port = env_or_int("DEX_GRPC_PORT", 5557);

export const client_id = env_or_fail_unless_shadow("DEX_CLIENT_ID");
export const client_secret = env_or_fail_unless_shadow("DEX_CLIENT_SECRET");
export const base_url = env_or_fail_unless_shadow("DEX_BASE_URL");

export const jwt_algorithms = env_or_default("DEX_JWT_ALGORITHMS", "RS256").split(",").map((a) => a.trim()).filter(
  Boolean,
);

export const grpc_tls = env_or_false("DEX_GRPC_TLS");
export const grpc_ca = env("DEX_GRPC_CA");
export const grpc_ca_path = env("DEX_GRPC_CA_PATH");
export const grpc_cert = env("DEX_GRPC_CERT");
export const grpc_cert_path = env("DEX_GRPC_CERT_PATH");
export const grpc_key = env("DEX_GRPC_KEY");
export const grpc_key_path = env("DEX_GRPC_KEY_PATH");
