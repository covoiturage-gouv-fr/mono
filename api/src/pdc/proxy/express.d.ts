import "express-session";

type SessionUser = { _id?: number; role?: string; permissions?: string[]; [key: string]: unknown };

declare module "express-session" {
  interface SessionData {
    user?: SessionUser;
    logged_in_at?: number;
    auth?: Record<string, unknown>;
  }
}

declare global {
  namespace Express {
    interface Request {
      stateless?: { user?: SessionUser & { operator_id?: number; email?: string } };
    }
  }
}
