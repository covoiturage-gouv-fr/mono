import process from "node:process";

// Valeurs lues à l'import de la configuration, jamais utilisées pour se connecter.
const placeholders: Record<string, string> = {
  APP_POSTGRES_URL: "postgres://user:pass@localhost:5432/db",
  APP_REDIS_URL: "redis://localhost:6379",
  APP_SESSION_SECRET: "x",
  APP_ROUTECACHE_AUTHTOKEN: "x",
  DEX_GRPC_HOST: "localhost:5557",
  DEX_CLIENT_ID: "x",
  DEX_CLIENT_SECRET: "x",
  DEX_BASE_URL: "http://localhost",
  PROCONNECT_CLIENT_ID: "x",
  PROCONNECT_CLIENT_SECRET: "x",
  PROCONNECT_BASE_URL: "http://localhost",
  AWS_ENDPOINT: "http://localhost",
  AWS_REGION: "x",
  APP_POSTGRES_INSECURE: "true",
  // Versions en recette servies aussi : le fuzz couvre la v3.5 et la v3.6.
  APP_API_VERSIONS: "3.3.0,3.4.0,3.5.0,3.6.0",
};
for (const [k, v] of Object.entries(placeholders)) process.env[k] ??= v;
