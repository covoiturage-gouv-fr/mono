import "express-session";
import type { UserScope } from "#/pdc/services/auth/providers/UserScopeRepository.ts";

type SessionUser = {
  _id: number;
  role?: string;
  permissions?: string[];
  operator_id?: number | null;
  territory_id?: number | null;
  scopes?: UserScope[];
  [key: string]: unknown;
};

declare module "express-session" {
  interface SessionData {
    user?: SessionUser;
    logged_in_at?: number;
    auth?: {
      state?: string;
      nonce?: string;
      codeVerifier?: string;
      attempt?: string;
      id_token?: string | number;
      test_login?: boolean;
    };
  }
}

declare global {
  namespace Express {
    interface Request {
      stateless?: { user?: { operator_id?: number; role?: string; email?: string; permissions?: string[] } };
    }
  }
}
