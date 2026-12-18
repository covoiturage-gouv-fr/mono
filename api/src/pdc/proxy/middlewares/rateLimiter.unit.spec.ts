import assert from "node:assert/strict";
import { describe, it } from "node:test";
import express, { type Request, type Response } from "express";
import { MemoryStore } from "express-rate-limit";
import { preAuthRateLimiter, rateLimiter, rateLimitFactor, rateLimitKey } from "./rateLimiter.ts";

const fakeReq = (
  ip: string,
  stateless?: { user?: { operator_id?: unknown } },
) => ({ ip, stateless } as unknown as Request);

describe("rateLimitKey", () => {
  it("keys an operator token by operator_id", () => {
    assert.deepStrictEqual(rateLimitKey(fakeReq("203.0.113.9", { user: { operator_id: 42 } })), "operator:42");
  });

  it("separates two operators behind the same IPv6 /56", () => {
    const a = rateLimitKey(fakeReq("2001:db8:0:1::1", { user: { operator_id: 1 } }));
    const b = rateLimitKey(fakeReq("2001:db8:0:1::2", { user: { operator_id: 2 } }));
    assert.notDeepStrictEqual(a, b);
  });

  it("keeps the same operator key across IPs", () => {
    const a = rateLimitKey(fakeReq("203.0.113.9", { user: { operator_id: 5 } }));
    const b = rateLimitKey(fakeReq("2001:db8::1", { user: { operator_id: 5 } }));
    assert.deepStrictEqual(a, b);
  });

  it("falls back to the /56 IP key without identity", () => {
    const a = rateLimitKey(fakeReq("2001:db8:0:1::1"));
    assert.deepStrictEqual(a, rateLimitKey(fakeReq("2001:db8:0:1:ffff::2")));
    assert.deepStrictEqual(a, "2001:db8::/56");
  });

  it("returns the raw IP for IPv4", () => {
    assert.deepStrictEqual(rateLimitKey(fakeReq("203.0.113.9")), "203.0.113.9");
  });

  it("ignores a stateless user without operator_id", () => {
    assert.deepStrictEqual(rateLimitKey(fakeReq("203.0.113.9", { user: {} })), "203.0.113.9");
  });

  it("ignores a non-integer or negative operator_id", () => {
    assert.deepStrictEqual(rateLimitKey(fakeReq("203.0.113.9", { user: { operator_id: "1; DEL *" } })), "203.0.113.9");
    assert.deepStrictEqual(rateLimitKey(fakeReq("203.0.113.9", { user: { operator_id: -3 } })), "203.0.113.9");
  });
});

// Les limiteurs d'authentification passent avant toute identité : sans jeton ils restent par IP.
describe("rateLimiter keying", () => {
  it("counts per operator when a token identity is present, per IP otherwise", async () => {
    const app = express();
    app.set("trust proxy", 1);
    app.use((req: Request, _res: Response, next: () => void) => {
      const id = req.headers["x-op"];
      if (id) (req as unknown as { stateless: unknown }).stateless = { user: { operator_id: Number(id) } };
      next();
    });
    app.use(rateLimiter({ max: 1, store: new MemoryStore() }));
    app.get("/", (_req: Request, res: Response) => res.send("ok"));
    const server = app.listen(0);
    await new Promise((resolve) => server.once("listening", resolve));
    const { port } = server.address() as { port: number };
    const hit = async (op?: string) => {
      const res = await fetch(`http://127.0.0.1:${port}/`, {
        headers: { "x-forwarded-for": "2001:db8:0:1::1", ...(op ? { "x-op": op } : {}) },
      });
      await res.text();
      return res.status;
    };
    try {
      assert.deepStrictEqual([await hit("1"), await hit("2"), await hit("1"), await hit(), await hit()], [
        200,
        200,
        429,
        200,
        429,
      ]);
    } finally {
      await new Promise((resolve) => server.close(resolve));
    }
  });
});

// Serveur Express réel derrière un proxy de confiance : req.ip vient de X-Forwarded-For.
async function withServer(max: number, fn: (hit: (ip: string) => Promise<number>) => Promise<void>) {
  const app = express();
  app.set("trust proxy", 1);
  app.use(rateLimiter({ max, store: new MemoryStore() }));
  app.get("/", (_req: Request, res: Response) => res.send("ok"));
  const server = app.listen(0);
  await new Promise((resolve) => server.once("listening", resolve));
  const { port } = server.address() as { port: number };
  const hit = async (ip: string) => {
    const res = await fetch(`http://127.0.0.1:${port}/`, { headers: { "x-forwarded-for": ip } });
    await res.text();
    return res.status;
  };
  try {
    await fn(hit);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

describe("rateLimiter", () => {
  it("blocks the third request from the same IPv4 address", async () => {
    await withServer(2, async (hit) => {
      const codes = [await hit("203.0.113.9"), await hit("203.0.113.9"), await hit("203.0.113.9")];
      assert.deepStrictEqual(codes, [200, 200, 429]);
    });
  });

  // Un client IPv6 dispose d'un /64 entier : compter par /128 revient à ne rien limiter.
  it("buckets IPv6 addresses of the same /64 together", async () => {
    await withServer(2, async (hit) => {
      const codes = [await hit("2001:db8:0:1::1"), await hit("2001:db8:0:1::2"), await hit("2001:db8:0:1::3")];
      assert.deepStrictEqual(codes, [200, 200, 429]);
    });
  });
});

describe("rateLimiter 429", () => {
  const limited = async (path: string) => {
    const app = express();
    app.use(rateLimiter({ max: 1, store: new MemoryStore() }));
    app.get("/{*any}", (_req: Request, res: Response) => res.send("ok"));
    const server = app.listen(0);
    await new Promise((resolve) => server.once("listening", resolve));
    const { port } = server.address() as { port: number };
    try {
      await (await fetch(`http://127.0.0.1:${port}${path}`)).text();
      const res = await fetch(`http://127.0.0.1:${port}${path}`);
      return {
        status: res.status,
        type: res.headers.get("content-type"),
        body: await res.json() as { type: string; status: number },
      };
    } finally {
      await new Promise((resolve) => server.close(resolve));
    }
  };

  it("v3.5+ : problem+json too-many-requests", async () => {
    const r = await limited("/v3.5/journeys");
    assert.deepStrictEqual(r.status, 429);
    assert.deepStrictEqual(r.type?.startsWith("application/problem+json"), true);
    assert.deepStrictEqual(r.body.type.endsWith("/v3.5/problems/too-many-requests"), true);
    assert.deepStrictEqual(r.body.status, 429);
  });

  it("v3.4 : corps historique inchangé", async () => {
    const r = await limited("/v3.4/journeys");
    assert.deepStrictEqual(r.status, 429);
    assert.deepStrictEqual(r.body, { error: { code: 429, message: "Too many requests" } });
  });
});

// Placé avant l'authentification : même avec une identité, le compteur reste par IP.
describe("preAuthRateLimiter", () => {
  const serve = async (fn: (port: number) => Promise<void>) => {
    const app = express();
    app.set("trust proxy", 1);
    app.use((req: Request, _res: Response, next: () => void) => {
      const id = req.headers["x-op"];
      if (id) (req as unknown as { stateless: unknown }).stateless = { user: { operator_id: Number(id) } };
      next();
    });
    app.use(preAuthRateLimiter({ max: 1, store: new MemoryStore() }));
    app.use((_req: Request, res: Response) => res.send("ok"));
    const server = app.listen(0);
    await new Promise((resolve) => server.once("listening", resolve));
    try {
      await fn((server.address() as { port: number }).port);
    } finally {
      await new Promise((resolve) => server.close(resolve));
    }
  };

  it("counts per IP, whatever the identity", async () => {
    await serve(async (port) => {
      const hit = async (ip: string, op: string) => {
        const res = await fetch(`http://127.0.0.1:${port}/`, { headers: { "x-forwarded-for": ip, "x-op": op } });
        await res.text();
        return res.status;
      };
      assert.deepStrictEqual([
        await hit("2001:db8:0:1::1", "1"),
        await hit("2001:db8:0:1::2", "2"),
        await hit("203.0.113.9", "1"),
      ], [
        200,
        429,
        200,
      ]);
    });
  });

  it("answers 429 in the format of the requested version", async () => {
    await serve(async (port) => {
      const get = async (path: string, ip: string) => {
        const res = await fetch(`http://127.0.0.1:${port}${path}`, { headers: { "x-forwarded-for": ip } });
        return {
          status: res.status,
          type: res.headers.get("content-type"),
          body: await res.json().catch(() => null) as { type: string },
        };
      };
      await get("/v3.5/journeys", "203.0.113.1");
      const v35 = await get("/v3.5/journeys", "203.0.113.1");
      assert.deepStrictEqual(v35.status, 429);
      assert.deepStrictEqual(v35.type?.startsWith("application/problem+json"), true);
      assert.deepStrictEqual(v35.body.type.endsWith("/v3.5/problems/too-many-requests"), true);

      await get("/v3.4/journeys", "203.0.113.2");
      const v34 = await get("/v3.4/journeys", "203.0.113.2");
      assert.deepStrictEqual(v34.status, 429);
      assert.deepStrictEqual(v34.body, { error: { code: 429, message: "Too many requests" } });
    });
  });
});

describe("rateLimitFactor", () => {
  it("applies APP_RATE_LIMIT_MAX_FACTOR outside hardened envs", () => {
    assert.deepStrictEqual(rateLimitFactor(false, { APP_ENV: "local", APP_RATE_LIMIT_MAX_FACTOR: "10" }), 10);
  });
  it("ignores the factor on auth routes in production, demo and shadow", () => {
    for (const APP_ENV of ["production", "demo", "shadow"]) {
      assert.deepStrictEqual(rateLimitFactor(false, { APP_ENV, APP_RATE_LIMIT_MAX_FACTOR: "10" }), 1);
    }
  });
  it("keeps the factor on scalable routes, defaults to 1 when invalid", () => {
    assert.deepStrictEqual(rateLimitFactor(true, { APP_ENV: "shadow", APP_RATE_LIMIT_MAX_FACTOR: "3" }), 3);
    assert.deepStrictEqual(rateLimitFactor(true, { APP_RATE_LIMIT_MAX_FACTOR: "nope" }), 1);
    assert.deepStrictEqual(rateLimitFactor(true, {}), 1);
  });
});
