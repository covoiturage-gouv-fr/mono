import { send } from "@/hooks/send";
import { AUTH_UNAUTHORIZED_EVENT, ApiError, UNREACHABLE_MESSAGE } from "@/hooks/useApi";
import { afterEach, describe, expect, it, vi } from "vitest";

const respond = (status: number, body?: unknown) =>
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(new Response(body === undefined ? null : JSON.stringify(body), { status })),
  );

describe("send", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("renvoie le corps JSON et envoie cookies, JSON et délai", async () => {
    respond(200, { id: 3 });

    expect(await send("POST", "https://api/x", { a: 1 })).toEqual({ id: 3 });

    const [url, init] = vi.mocked(fetch).mock.calls[0];
    expect(url).toBe("https://api/x");
    expect(init).toMatchObject({ method: "POST", credentials: "include", body: '{"a":1}' });
    expect(init?.signal).toBeInstanceOf(AbortSignal);
  });

  it("renvoie undefined sur une réponse vide", async () => {
    respond(204);
    expect(await send("DELETE", "https://api/x")).toBeUndefined();
  });

  it("lève un ApiError traduit et signale le 401", async () => {
    respond(401, "jwt expired");
    const target = new EventTarget();
    const received: string[] = [];
    target.addEventListener(AUTH_UNAUTHORIZED_EVENT, (e) => received.push(e.type));
    vi.stubGlobal("window", target);

    const error = await send("POST", "https://api/x").catch((e: unknown) => e);

    expect(error).toBeInstanceOf(ApiError);
    expect((error as ApiError).message).toBe("Votre session a expiré, reconnectez-vous.");
    expect(received).toEqual([AUTH_UNAUTHORIZED_EVENT]);
  });

  it("utilise le traducteur d'erreur fourni", async () => {
    respond(400, "x");
    await expect(send("POST", "https://api/x", undefined, () => "Adresse invalide")).rejects.toThrow("Adresse invalide");
  });

  it("traduit l'échec réseau et le délai dépassé", async () => {
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new TypeError("Failed to fetch")));
    await expect(send("POST", "https://api/x")).rejects.toThrow(UNREACHABLE_MESSAGE);

    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new DOMException("t", "TimeoutError")));
    await expect(send("POST", "https://api/x")).rejects.toThrow(UNREACHABLE_MESSAGE);
  });
});
