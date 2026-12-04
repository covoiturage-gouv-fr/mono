import { env_or_default } from "@/lib/env/index.ts";

// Clé RSA (PEM PKCS#8) des jetons api-datalake (GET /auth/token). Vide : route en 503, JWKS vide.
export const signing_key = env_or_default("APP_TOKEN_SIGNING_KEY", "");
