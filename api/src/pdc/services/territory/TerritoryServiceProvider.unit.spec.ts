import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { ConfigInterfaceResolver } from "@/ilos/common/index.ts";

// Variables factices : les configs lisent l'environnement à l'import, d'où les imports dynamiques.
const ENV: Record<string, string> = {
  APP_ENV: "local",
  NODE_ENV: "test",
  APP_POSTGRES_INSECURE: "true",
  APP_REDIS_INSECURE: "true",
  APP_REDIS_URL: "redis://localhost:6379",
  APP_POSTGRES_URL: "postgres://u:p@localhost:5432/db",
  APP_RATE_LIMIT_MAX_FACTOR: "1",
  APP_APDF_S3_UPLOAD_ENABLED: "false",
  APP_APDF_SHOW_LAST_MONTH: "false",
  APP_MAIL_FROM_EMAIL: "a@x.test",
  APP_MAIL_DEBUG_EMAIL: "a@x.test",
  DEX_GRPC_HOST: "x.test:1",
};
const PLACEHOLDERS = [
  "APP_API_URL",
  "APP_APP_URL",
  "APP_CERT_URL",
  "APP_INSEE_API_KEY",
  "APP_JOURNEY_DB",
  "APP_MAIL_DEBUG_NAME",
  "APP_MAIL_FROM_NAME",
  "APP_MAIL_SMTP_URL",
  "APP_ROUTECACHE_AUTHTOKEN",
  "APP_RPC_ENDPOINT",
  "APP_SENTRY_DSN",
  "APP_SESSION_NAME",
  "APP_SESSION_SECRET",
  "APP_VERSION",
  "AWS_BUCKET_PREFIX",
  "AWS_ENDPOINT",
  "AWS_REGION",
  "BREVO_API_KEY",
  "BREVO_API_URL",
  "DATALAKE_INTERNAL_KEY",
  "DATALAKE_INTERNAL_URL",
  "DEX_BASE_URL",
  "DEX_CLIENT_ID",
  "DEX_CLIENT_SECRET",
  "PROCONNECT_BASE_URL",
  "PROCONNECT_CLIENT_ID",
  "PROCONNECT_CLIENT_SECRET",
];

// Chaque service a sa propre config : SessionRepository lit connections.redis dans celle de son conteneur.
describe("config des services utilisant SessionRepository", () => {
  for (const service of ["territory", "dashboard"] as const) {
    it(`${service} résout connections.redis`, async () => {
      for (const key of PLACEHOLDERS) if (!Deno.env.get(key)) Deno.env.set(key, "http://x.test");
      for (const [key, value] of Object.entries(ENV)) if (!Deno.env.get(key)) Deno.env.set(key, value);

      const { Kernel } = await import("@/pdc/proxy/Kernel.ts");
      const { TerritoryServiceProvider } = await import("./TerritoryServiceProvider.ts");
      const { DashboardServiceProvider } = await import("../dashboard/DashboardServiceProvider.ts");
      const provider = service === "territory" ? TerritoryServiceProvider : DashboardServiceProvider;

      const kernel = new Kernel();
      await kernel.register();
      try {
        // deno-lint-ignore no-explicit-any
        const child = kernel.getContainer().get(provider as any) as any;
        const config = child.getContainer().get(ConfigInterfaceResolver);
        assertEquals(typeof config.get("connections.redis"), "object");
      } finally {
        await kernel.shutdown();
      }
    });
  }
});
