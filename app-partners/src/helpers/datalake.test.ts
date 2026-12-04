import { datalakeFetch, resetDatalakeToken } from "@/helpers/datalake";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });

// Réponses servies dans l'ordre des appels ; chaque appel est tracé (url, init).
const serve = (...responses: Response[]) =>
  vi.spyOn(globalThis, "fetch").mockImplementation(() => {
    const next = responses.shift();
    if (!next) throw new Error("appel inattendu");
    return Promise.resolve(next);
  });

const STATS_URL = "https://dlk.example/partners/campaigns/1/incentive/month";

beforeEach(() => resetDatalakeToken());
afterEach(() => vi.restoreAllMocks());

describe("datalakeFetch", () => {
  it("obtient un jeton par la session puis appelle le datalake sans cookie", async () => {
    const spy = serve(json({ token: "t1", expires_in: 600 }), json([]));

    const res = await datalakeFetch(STATS_URL);

    expect(res.status).toBe(200);
    const [tokenUrl, tokenInit] = spy.mock.calls[0] as [string, RequestInit];
    expect(tokenUrl).toMatch(/\/auth\/token$/);
    expect(tokenInit.credentials).toBe("include");
    const [url, init] = spy.mock.calls[1] as [string, RequestInit];
    expect(url).toBe(STATS_URL);
    expect(new Headers(init.headers).get("Authorization")).toBe("Bearer t1");
    expect(init.credentials).toBe("omit");
  });

  it("réutilise le jeton tant qu'il est valide", async () => {
    const spy = serve(json({ token: "t1", expires_in: 600 }), json([]), json([]));

    await datalakeFetch(STATS_URL);
    await datalakeFetch(STATS_URL);

    expect(spy).toHaveBeenCalledTimes(3);
  });

  it("ne demande qu'un jeton pour des appels simultanés", async () => {
    const spy = serve(json({ token: "t1", expires_in: 600 }), json([]), json([]));

    await Promise.all([datalakeFetch(STATS_URL), datalakeFetch(STATS_URL)]);

    expect((spy.mock.calls as [string][]).filter(([u]) => u.endsWith("/auth/token"))).toHaveLength(1);
  });

  it("redemande un jeton et rejoue une fois sur 401 du datalake", async () => {
    const spy = serve(
      json({ token: "t1", expires_in: 600 }),
      json({ detail: "unauthorized" }, 401),
      json({ token: "t2", expires_in: 600 }),
      json([]),
    );

    const res = await datalakeFetch(STATS_URL);

    expect(res.status).toBe(200);
    const [, init] = spy.mock.calls[3] as [string, RequestInit];
    expect(new Headers(init.headers).get("Authorization")).toBe("Bearer t2");
  });

  it("renvoie le 401 de la session sans appeler le datalake", async () => {
    const spy = serve(json({ error: "unauthorized" }, 401));

    const res = await datalakeFetch(STATS_URL);

    expect(res.status).toBe(401);
    expect(spy).toHaveBeenCalledTimes(1);
  });
});
