import { assertEquals } from "dep:assert";
import express, { type NextFunction, type Request, type Response } from "dep:express";
import { describe, it } from "dep:testing-bdd";
import { type AccessLogFields, accessLogMiddleware } from "./accessLogMiddleware.ts";

type Hit = (path: string, init?: RequestInit) => Promise<AccessLogFields>;

// Serveur Express réel derrière un proxy de confiance, comme en production.
async function withServer(fn: (hit: Hit, lines: AccessLogFields[]) => Promise<void>) {
  const lines: AccessLogFields[] = [];
  let logged = () => {};
  const app = express();
  app.set("trust proxy", 1);
  app.use(accessLogMiddleware((fields) => {
    lines.push(fields);
    logged();
  }));
  app.use(express.json());
  app.use((req: Request, _res: Response, next: NextFunction) => {
    const user = { _id: 12, role: "territory.admin", email: "jane@example.org" };
    if (req.headers["x-test-auth"] === "session") Object.assign(req, { session: { user } });
    if (req.headers["x-test-auth"] === "token") {
      Object.assign(req, { stateless: { user: { operator_id: 9, role: "operator.application", email: "key-id" } } });
    }
    next();
  });
  app.post("/:api_version/journeys/:id", (_req: Request, res: Response) => res.status(201).json({ ok: true }));
  app.get(
    "/:api_version/guarded/:id",
    (_req: Request, _res: Response, next: NextFunction) => next(new Error("denied")),
  );
  const sub = express.Router();
  sub.get("/items/:id", (_req: Request, res: Response) => res.send("ok"));
  app.use("/:api_version/sub", sub);
  app.get("/slow", (_req: Request, res: Response) => setTimeout(() => res.send("ok"), 30));
  app.use((_err: Error, _req: Request, res: Response, _next: NextFunction) => res.status(401).end());

  const server = app.listen(0);
  await new Promise((resolve) => server.once("listening", resolve));
  const { port } = server.address() as { port: number };
  const hit: Hit = async (path, init = {}) => {
    const done = new Promise<void>((resolve) => (logged = resolve));
    await (await fetch(`http://127.0.0.1:${port}${path}`, init)).text();
    await done;
    return lines.at(-1)!;
  };
  try {
    await fn(hit, lines);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

describe("accessLogMiddleware", () => {
  it("logs method, real path, status and duration when the response finishes", async () => {
    await withServer(async (hit) => {
      const line = await hit("/v3/journeys/abc-123?token=secret", { method: "POST" });
      assert.deepStrictEqual(line.method, "POST");
      assert.deepStrictEqual(line.route, "/v3/journeys/abc-123");
      assert.deepStrictEqual(line.route_pattern, "/:api_version/journeys/:id");
      assert.deepStrictEqual(line.status, 201);
      assert.deepStrictEqual(Number.isInteger(line.duration_ms), true);

      const slow = await hit("/slow");
      assert.deepStrictEqual(slow.duration_ms >= 25, true);
    });
  });

  it("takes the IP added by the trusted proxy, not a forged left-most one", async () => {
    await withServer(async (hit) => {
      const line = await hit("/slow", { headers: { "x-forwarded-for": "10.0.0.1, 203.0.113.9" } });
      assert.deepStrictEqual(line.ip, "203.0.113.9");
    });
  });

  it("ignores a forged X-Real-IP", async () => {
    await withServer(async (hit) => {
      const line = await hit("/slow", { headers: { "x-real-ip": "10.0.0.1", "x-forwarded-for": "203.0.113.9" } });
      assert.deepStrictEqual(line.ip, "203.0.113.9");
    });
  });

  it("keeps the request id sent by the proxy, and no key without it", async () => {
    await withServer(async (hit) => {
      const id = "5f2a9c0e7b1d4e3f8a6b5c4d3e2f1a0b";
      assert.deepStrictEqual((await hit("/slow", { headers: { "x-request-id": id } })).request_id, id);
      assert.deepStrictEqual("request_id" in (await hit("/slow")), false);
    });
  });

  it("bounds and filters the logged header values", async () => {
    await withServer(async (hit) => {
      const line = await hit("/slow", {
        headers: { "x-request-id": "a".repeat(200), "x-pentest-id": 'EY JD","status":200,"x":"' },
      });
      assert.deepStrictEqual(line.request_id, "a".repeat(64));
      assert.deepStrictEqual(line.pentest_id, "EY_JD___status_:200__x_:_");
    });
  });

  it("has no pentest_id key without the header", async () => {
    await withServer(async (hit) => {
      assert.deepStrictEqual("pentest_id" in (await hit("/slow")), false);
      assert.deepStrictEqual((await hit("/slow", { headers: { "x-pentest-id": "EY-JD" } })).pentest_id, "EY-JD");
    });
  });

  it("logs sub and role of a session user or of an operator token, nothing when anonymous", async () => {
    await withServer(async (hit) => {
      const session = await hit("/slow", { headers: { "x-test-auth": "session" } });
      assert.deepStrictEqual([session.sub, session.role], ["user:12", "territory.admin"]);

      const token = await hit("/slow", { headers: { "x-test-auth": "token" } });
      assert.deepStrictEqual([token.sub, token.role], ["operator:9", "operator.application"]);

      const anonymous = await hit("/slow");
      assert.deepStrictEqual("sub" in anonymous || "role" in anonymous, false);
    });
  });

  it("never logs query string, body, cookie, token or email", async () => {
    await withServer(async (hit) => {
      const line = await hit("/v3/journeys/abc-123?token=qs-secret", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "authorization": "Bearer bearer-secret",
          "cookie": "sid=cookie-secret",
          "x-test-auth": "session",
        },
        body: JSON.stringify({ password: "body-secret" }),
      });
      const raw = JSON.stringify(line);
      for (const secret of ["qs-secret", "bearer-secret", "cookie-secret", "body-secret", "example.org"]) {
        assert.deepStrictEqual(raw.includes(secret), false, secret);
      }
      assert.deepStrictEqual(
        Object.keys(line).sort(),
        ["api_version", "duration_ms", "ip", "method", "role", "route", "route_pattern", "status", "sub"],
      );
    });
  });

  it("logs the called api_version next to the real path, and no key on a non-versioned route", async () => {
    await withServer(async (hit) => {
      const versioned = await hit("/v3.1/journeys/abc-123", { method: "POST" });
      assert.deepStrictEqual(versioned.api_version, "v3.1");
      assert.deepStrictEqual(versioned.route, "/v3.1/journeys/abc-123");

      assert.deepStrictEqual("api_version" in (await hit("/slow")), false);
    });
  });

  it("keeps api_version when a route middleware fails and the error handler answers", async () => {
    await withServer(async (hit) => {
      const line = await hit("/v3.1/guarded/877");
      assert.deepStrictEqual(line.status, 401);
      assert.deepStrictEqual(line.route_pattern, "/:api_version/guarded/:id");
      assert.deepStrictEqual(line.api_version, "v3.1");
    });
  });

  it("does not log a malformed api_version raw", async () => {
    await withServer(async (hit) => {
      for (const garbage of ["..%2F..%2Fetc", "a".repeat(500), "v3%20status=200"]) {
        const line = await hit(`/${garbage}/journeys/abc-123`, { method: "POST" });
        assert.deepStrictEqual("api_version" in line, false, garbage.slice(0, 20));
      }
    });
  });

  it("logs the full real path of a request served by a sub-router, without query string", async () => {
    await withServer(async (hit) => {
      const line = await hit("/v3/sub/items/42?token=secret");
      assert.deepStrictEqual(line.route, "/v3/sub/items/42");
      assert.deepStrictEqual(line.route_pattern, "/v3/sub/items/:id");
    });
  });

  it("logs the sanitized real path of unmatched requests, without route_pattern", async () => {
    await withServer(async (hit) => {
      const line = await hit("/nowhere/abc-123?x=1");
      assert.deepStrictEqual(line.status, 404);
      assert.deepStrictEqual(line.route, "/nowhere/abc-123");
      assert.deepStrictEqual("route_pattern" in line, false);
    });
  });

  it("filters the characters of a caller-controlled path", async () => {
    await withServer(async (hit) => {
      const line = await hit("/v3/journeys/a%20b%0Ac=d%22%7D?token=secret", { method: "POST" });
      assert.deepStrictEqual(line.route, "/v3/journeys/a_20b_0Ac_d_22_7D");
      assert.deepStrictEqual(JSON.stringify(line).includes("secret"), false);
    });
  });

  it("keeps a path with the longest operator_journey_id (256) whole and bounds longer ones", async () => {
    await withServer(async (hit) => {
      const path = `/v3.1/journeys/${"a".repeat(256)}/cancel`;
      assert.deepStrictEqual((await hit(path)).route, path);
      assert.deepStrictEqual((await hit(`/${"b".repeat(5000)}`)).route?.length, 512);
    });
  });
});
