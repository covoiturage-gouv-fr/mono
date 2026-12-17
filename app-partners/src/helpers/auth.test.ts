import {
  SERVICE_UNAVAILABLE_MESSAGE,
  getRolesList,
  getUserSession,
  isEditableRole,
  postAuthContext,
  postAuthLogout,
  proconnectAccountUrl,
  switchableScopes,
} from "@/helpers/auth";
import { afterEach, describe, expect, it, vi } from "vitest";

describe("getUserSession", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("renvoie l'utilisateur quand /auth/me répond 200", async () => {
    const user = { _id: 7, role: "territory.admin" };
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(JSON.stringify(user), { status: 200 })));

    expect(await getUserSession()).toEqual(user);
  });

  it("renvoie undefined quand /auth/me répond 401", async () => {
    const body = { error: { code: 401, message: "Unauthorized Error" } };
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(JSON.stringify(body), { status: 401 })));

    expect(await getUserSession()).toBeUndefined();
  });

  it.each([500, 503, 429])("lève une erreur lisible sur un %i au lieu de passer pour anonyme", async (status) => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response("oops", { status })));

    await expect(getUserSession()).rejects.toThrow(SERVICE_UNAVAILABLE_MESSAGE);
  });

  it("lève la même erreur sur un JSON invalide", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response("<html>", { status: 200 })));

    await expect(getUserSession()).rejects.toThrow(SERVICE_UNAVAILABLE_MESSAGE);
  });
});

describe("postAuthContext", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("traduit un échec réseau", async () => {
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new TypeError("Failed to fetch")));

    await expect(postAuthContext(3)).rejects.toThrow("Le service est momentanément injoignable");
  });

  it("traduit le refus de périmètre", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response("Forbidden", { status: 403 })));

    await expect(postAuthContext(3)).rejects.toThrow("Périmètre non autorisé");
  });
});

describe("isEditableRole", () => {
  it("n'accepte que les rôles attribuables depuis l'interface", () => {
    expect(isEditableRole("territory.admin")).toBe(true);
    expect(isEditableRole("operator.user")).toBe(true);
    expect(isEditableRole("registry.user")).toBe(false);
    expect(isEditableRole("territory.demo")).toBe(false);
    expect(isEditableRole("anonymous")).toBe(false);
  });
});

describe("getRolesList", () => {
  it("limite un admin à sa famille de rôles", () => {
    expect(getRolesList("territory.admin").every((r) => r.startsWith("territory."))).toBe(true);
    expect(getRolesList("operator.admin").every((r) => r.startsWith("operator."))).toBe(true);
  });

  it("ne propose que des rôles attribuables", () => {
    expect(getRolesList("registry.admin").every(isEditableRole)).toBe(true);
  });
});

describe("switchableScopes", () => {
  const scopes = [
    { territory_id: 1, label: "IDFM" },
    { territory_id: 2, label: "Lyon" },
  ];

  it("liste les territoires quand il y en a au moins deux", () => {
    expect(switchableScopes({ scopes }, true)).toEqual(scopes);
  });

  it("ne propose rien avec un seul territoire", () => {
    expect(switchableScopes({ scopes: [scopes[0]] }, true)).toEqual([]);
  });

  it("ignore les périmètres opérateur", () => {
    expect(switchableScopes({ scopes: [...scopes, { operator_id: 3, label: "Op" }] }, true)).toEqual(scopes);
  });

  it("ne propose rien flag coupé ou sans utilisateur", () => {
    expect(switchableScopes({ scopes }, false)).toEqual([]);
    expect(switchableScopes(undefined, true)).toEqual([]);
  });
});

describe("proconnectAccountUrl", () => {
  it("utilise l'URI configurée", () => {
    expect(proconnectAccountUrl("https://identite-sandbox.proconnect.gouv.fr/personal-information")).toBe(
      "https://identite-sandbox.proconnect.gouv.fr/personal-information",
    );
  });

  it("replie sur la production quand la variable est vide", () => {
    expect(proconnectAccountUrl("")).toBe("https://identite.proconnect.gouv.fr/personal-information");
    expect(proconnectAccountUrl(undefined)).toBe("https://identite.proconnect.gouv.fr/personal-information");
  });
});

describe("postAuthLogout", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("poste /auth/logout avec les cookies et renvoie l'URL de déconnexion", async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValue(new Response(JSON.stringify({ redirect_url: "https://idp.example/logout" }), { status: 200 }));
    vi.stubGlobal("fetch", fetchMock);

    expect(await postAuthLogout()).toEqual({ redirect_url: "https://idp.example/logout" });
    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(String(url)).toMatch(/\/auth\/logout$/);
    expect(init).toMatchObject({ method: "POST", credentials: "include" });
  });
});
