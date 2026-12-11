import { expect } from "dep:expect";
import { describe, it } from "dep:testing-bdd";
import {
  ADMIN_EMAIL,
  ADMIN_PASSWORD,
  MULTI_EMAIL,
  MULTI_PASSWORD,
  OPERATOR_EMAIL,
  OPERATOR_PASSWORD,
  TERRITORY_EMAIL,
  TERRITORY_IDFM_ID,
  TERRITORY_LYON_ID,
  TERRITORY_PASSWORD,
} from "../../config.ts";
import { API } from "../../lib/API.ts";

/**
 * Multi-périmètre (GEN-686) : un compte territoire porte plusieurs SIRET,
 * bascule de contexte et administration des périmètres depuis le dashboard.
 */

type SessionUser = {
  _id: number;
  role: string;
  territory_id: number | null;
  operator_id: number | null;
  scopes: Array<{ territory_id?: number; operator_id?: number; label: string; siret?: string }>;
};

type UserRow = {
  id: number;
  email: string;
  role: string;
  territory_id: number | null;
  operator_id: number | null;
  login_siret?: string | null;
  scopes_count: number;
  scopes: Array<{ territory_id: number; is_default: boolean }>;
};

const me = async (http: API): Promise<SessionUser> => (await http.get<SessionUser>("/auth/me")).body;

const findUser = async (http: API, email: string): Promise<UserRow> => {
  const params = new URLSearchParams({ search: email });
  const res = await http.get<{ data: UserRow[] }>("/v3/dashboard/users", params);
  const row = res.body.data.find((u) => u.email === email);
  if (!row) throw new Error(`user ${email} introuvable dans la liste`);
  return row;
};

describe("Multi-périmètre : session et bascule de contexte", () => {
  it("expose les périmètres du compte et son défaut", async () => {
    const http = new API();
    await http.callback(MULTI_EMAIL, MULTI_PASSWORD);

    const user = await me(http);
    expect(user.role).toBe("territory.admin");
    expect(user.scopes.map((s) => s.territory_id).sort()).toEqual([TERRITORY_IDFM_ID, TERRITORY_LYON_ID]);
    // Le contexte actif est un des périmètres accordés (lequel dépend du défaut en base).
    expect(user.scopes.some((s) => s.territory_id === user.territory_id)).toBe(true);
    // Le libellé et le SIRET viennent des tables territoire/entreprise, pas d'un identifiant brut.
    expect(user.scopes.every((s) => typeof s.label === "string" && s.label.length > 0)).toBe(true);
    expect(new Set(user.scopes.map((s) => s.siret)).size).toBe(2);
  });

  it("bascule vers un périmètre accordé et la session suit", async () => {
    const http = new API();
    await http.callback(MULTI_EMAIL, MULTI_PASSWORD);

    // Cible = l'autre périmètre accordé, quel que soit le défaut en base.
    const before = await me(http);
    const target = before.territory_id === TERRITORY_LYON_ID ? TERRITORY_IDFM_ID : TERRITORY_LYON_ID;

    const res = await http.post<{ territory_id: number; label: string }>("/auth/context", {
      territory_id: target,
    });
    expect(res.status).toBe(200);
    expect(res.body.territory_id).toBe(target);
    expect(res.body.label.length > 0).toBe(true);

    const user = await me(http);
    expect(user.territory_id).toBe(target);
    expect(user.operator_id).toBe(null);
  });

  it("refuse un périmètre non accordé (403)", async () => {
    const http = new API();
    await http.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);

    const res = await http.post("/auth/context", { territory_id: TERRITORY_LYON_ID });
    expect(res.status).toBe(403);

    // La session reste sur le périmètre d'origine après un refus.
    expect((await me(http)).territory_id).toBe(TERRITORY_IDFM_ID);
  });

  it("refuse la bascule à un compte opérateur (403)", async () => {
    const http = new API();
    await http.callback(OPERATOR_EMAIL, OPERATOR_PASSWORD);

    const res = await http.post("/auth/context", { territory_id: TERRITORY_IDFM_ID });
    expect(res.status).toBe(403);
  });

  it("refuse un territory_id invalide (400)", async () => {
    const http = new API();
    await http.callback(MULTI_EMAIL, MULTI_PASSWORD);

    expect((await http.post("/auth/context", { territory_id: 0 })).status).toBe(400);
    expect((await http.post("/auth/context", { territory_id: "1" })).status).toBe(400);
    expect((await http.post("/auth/context", {})).status).toBe(400);
  });

  it("refuse la bascule sans session (401)", async () => {
    const http = new API();
    const res = await http.post("/auth/context", { territory_id: TERRITORY_IDFM_ID });
    expect(res.status).toBe(401);
  });
});

describe("Multi-périmètre : administration des utilisateurs", () => {
  it("la liste expose les périmètres et leur nombre", async () => {
    const http = new API();
    await http.callback(ADMIN_EMAIL, ADMIN_PASSWORD);

    const row = await findUser(http, MULTI_EMAIL);
    expect(row.scopes_count).toBe(2);
    expect(row.scopes.filter((s) => s.is_default).length).toBe(1);
  });

  it("registry.admin crée un compte multi-périmètre, puis change son défaut", async () => {
    const http = new API();
    await http.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const email = `e2e-multi-${Date.now()}@example.com`;

    const created = await http.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Multi",
      email,
      role: "territory.admin",
      login_siret: "13002526500013",
      scopes: [
        { territory_id: TERRITORY_IDFM_ID, is_default: true },
        { territory_id: TERRITORY_LYON_ID },
      ],
    });
    expect(created.status).toBe(200);

    let row = await findUser(http, email);
    expect(row.scopes_count).toBe(2);
    expect(row.territory_id).toBe(TERRITORY_IDFM_ID);
    expect(row.login_siret).toBe("13002526500013");

    // La ligne renvoyée par la liste doit pouvoir être réémise telle quelle par le formulaire.
    const updated = await http.put("/v3/dashboard/user", {
      id: row.id,
      firstname: "E2E",
      lastname: "Multi",
      email,
      role: "territory.admin",
      operator_id: null,
      territory_id: row.territory_id,
      login_siret: row.login_siret,
      scopes: [
        { territory_id: TERRITORY_IDFM_ID, is_default: false },
        { territory_id: TERRITORY_LYON_ID, is_default: true },
      ],
    });
    expect(updated.status).toBe(200);

    row = await findUser(http, email);
    expect(row.territory_id).toBe(TERRITORY_LYON_ID);
    expect(row.scopes_count).toBe(2);

    // Nettoyage : suppression complète du compte.
    expect((await http.delete(`/v3/dashboard/user/${row.id}`)).status).toBe(200);
  });

  it("un admin de territoire modifie un compte sans amputer ses autres périmètres", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const email = `e2e-keep-${Date.now()}@example.com`;
    await admin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Keep",
      email,
      role: "territory.user",
      scopes: [
        { territory_id: TERRITORY_IDFM_ID, is_default: true },
        { territory_id: TERRITORY_LYON_ID },
      ],
    });
    const row = await findUser(admin, email);

    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    const updated = await territoryAdmin.put("/v3/dashboard/user", {
      id: row.id,
      firstname: "E2E",
      lastname: "Renommé",
      email,
      role: "territory.user",
      operator_id: null,
      territory_id: TERRITORY_IDFM_ID,
    });
    expect(updated.status).toBe(200);

    expect((await findUser(admin, email)).scopes_count).toBe(2);

    await admin.delete(`/v3/dashboard/user/${row.id}`);
  });

  it("la liste masque périmètres et SIRET de connexion sans la permission", async () => {
    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);

    const row = await findUser(territoryAdmin, MULTI_EMAIL);
    // Le compteur reste (il porte les libellés de suppression), le détail disparaît.
    expect(row.scopes_count).toBe(2);
    expect(row.scopes).toEqual([]);
    expect(row.login_siret).toBe(undefined);
  });

  it("un admin de territoire ne peut octroyer aucun périmètre, ni un login_siret", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const email = `e2e-guard-${Date.now()}@example.com`;
    await admin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Guard",
      email,
      role: "territory.user",
      scopes: [{ territory_id: TERRITORY_IDFM_ID, is_default: true }],
    });
    const row = await findUser(admin, email);

    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    const body = {
      id: row.id,
      firstname: "E2E",
      lastname: "Guard",
      email,
      role: "territory.user",
      operator_id: null,
      territory_id: TERRITORY_IDFM_ID,
    };

    // Territoire étranger comme territoire propre : `scopes[]` est réservé, sans exception.
    expect(
      (await territoryAdmin.put("/v3/dashboard/user", {
        ...body,
        scopes: [{ territory_id: TERRITORY_LYON_ID }],
      })).status,
    ).toBe(403);

    expect(
      (await territoryAdmin.put("/v3/dashboard/user", {
        ...body,
        scopes: [{ territory_id: TERRITORY_IDFM_ID, is_default: true }],
      })).status,
    ).toBe(403);

    expect((await territoryAdmin.put("/v3/dashboard/user", { ...body, login_siret: "13002526500013" })).status).toBe(
      403,
    );

    await admin.delete(`/v3/dashboard/user/${row.id}`);
  });

  it("une modification par un admin de territoire ne touche ni le SIRET ni le pivot", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const email = `e2e-siren-${Date.now()}@example.com`;
    await admin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Siren",
      email,
      role: "territory.user",
      login_siret: "13002526500013",
      scopes: [{ territory_id: TERRITORY_IDFM_ID, is_default: true }],
    });
    const row = await findUser(admin, email);

    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    const updated = await territoryAdmin.put("/v3/dashboard/user", {
      id: row.id,
      firstname: "E2E",
      lastname: "Renommé",
      email,
      role: "territory.user",
      // Champs de périmètre envoyés par l'appelant : ils ne doivent pas atteindre le pivot.
      operator_id: 1,
      territory_id: TERRITORY_IDFM_ID,
    });
    expect(updated.status).toBe(200);

    // Le SIRET de connexion survit : sinon le compte ne pourrait plus s'authentifier.
    const after = await findUser(admin, email);
    expect(after.login_siret).toBe("13002526500013");
    expect(after.scopes_count).toBe(1);
    expect(after.operator_id).toBe(null);

    await admin.delete(`/v3/dashboard/user/${after.id}`);
  });

  it("un admin rattaché aux territoires A et B modifie un compte rattaché à A et B", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const email = `e2e-both-${Date.now()}@example.com`;
    await admin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Both",
      email,
      role: "territory.user",
      scopes: [
        { territory_id: TERRITORY_IDFM_ID, is_default: true },
        { territory_id: TERRITORY_LYON_ID },
      ],
    });
    const row = await findUser(admin, email);

    const multiAdmin = new API();
    await multiAdmin.callback(MULTI_EMAIL, MULTI_PASSWORD);
    const updated = await multiAdmin.put("/v3/dashboard/user", {
      id: row.id,
      firstname: "E2E",
      lastname: "Renommé",
      email,
      role: "territory.user",
    });
    expect(updated.status).toBe(200);
    expect((await findUser(admin, email)).scopes_count).toBe(2);

    await admin.delete(`/v3/dashboard/user/${row.id}`);
  });

  it("un admin de territoire ne modifie pas un compte rattaché aussi à un territoire qu'il n'a pas", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const email = `e2e-shared-${Date.now()}@example.com`;
    await admin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Shared",
      email,
      role: "territory.user",
      scopes: [
        { territory_id: TERRITORY_IDFM_ID, is_default: true },
        { territory_id: TERRITORY_LYON_ID },
      ],
    });
    const row = await findUser(admin, email);

    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    const attempt = await territoryAdmin.put("/v3/dashboard/user", {
      id: row.id,
      firstname: "E2E",
      lastname: "Shared",
      email: `renamed-${Date.now()}@example.com`,
      role: "territory.user",
    });
    expect(attempt.status).toBe(403);
    expect((await findUser(admin, email)).scopes_count).toBe(2);

    await admin.delete(`/v3/dashboard/user/${row.id}`);
  });

  it("un admin de territoire n'attribue pas un rôle d'une autre famille (création et modification)", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const email = `e2e-family-${Date.now()}@example.com`;
    await admin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Family",
      email,
      role: "territory.user",
      scopes: [{ territory_id: TERRITORY_IDFM_ID, is_default: true }],
    });
    const row = await findUser(admin, email);

    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    const created = await territoryAdmin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Family",
      email: `e2e-family-create-${Date.now()}@example.com`,
      role: "operator.user",
      operator_id: 1,
    });
    expect(created.status).toBe(403);

    const updated = await territoryAdmin.put("/v3/dashboard/user", {
      id: row.id,
      firstname: "E2E",
      lastname: "Family",
      email,
      role: "operator.user",
    });
    expect(updated.status).toBe(403);
    expect((await findUser(admin, email)).role).toBe("territory.user");

    await admin.delete(`/v3/dashboard/user/${row.id}`);
  });

  it("un e-mail déjà utilisé est refusé en création et en modification (409)", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const first = `e2e-dup-a-${Date.now()}@example.com`;
    const second = `e2e-dup-b-${Date.now()}@example.com`;
    const body = {
      firstname: "E2E",
      lastname: "Dup",
      role: "territory.user",
      scopes: [{ territory_id: TERRITORY_IDFM_ID, is_default: true }],
    };
    expect((await admin.post("/v3/dashboard/user", { ...body, email: first })).status).toBe(200);
    expect((await admin.post("/v3/dashboard/user", { ...body, email: second })).status).toBe(200);

    // Casse différente : l'e-mail est normalisé en minuscules avant comparaison.
    expect((await admin.post("/v3/dashboard/user", { ...body, email: first.toUpperCase() })).status).toBe(409);

    const target = await findUser(admin, second);
    expect((await admin.put("/v3/dashboard/user", { ...body, id: target.id, email: first })).status).toBe(409);

    await admin.delete(`/v3/dashboard/user/${(await findUser(admin, first)).id}`);
    await admin.delete(`/v3/dashboard/user/${target.id}`);
  });

  it("un admin de territoire ne peut rattacher un compte créé qu'à son propre périmètre", async () => {
    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);

    // Territoire étranger annoncé dans le corps : refusé par le contrôle de périmètre.
    const foreign = await territoryAdmin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Foreign",
      email: `e2e-foreign-create-${Date.now()}@example.com`,
      role: "territory.user",
      operator_id: null,
      territory_id: TERRITORY_LYON_ID,
    });
    expect(foreign.status).toBe(403);

    // Opérateur annoncé dans le corps : ignoré, le compte reste sur le territoire de l'appelant.
    const email = `e2e-plant-${Date.now()}@example.com`;
    const created = await territoryAdmin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Plant",
      email,
      role: "territory.user",
      operator_id: 1,
      territory_id: TERRITORY_IDFM_ID,
    });
    expect(created.status).toBe(200);

    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const row = await findUser(admin, email);
    expect(row.operator_id).toBe(null);
    expect(row.scopes.map((sc) => sc.territory_id)).toEqual([TERRITORY_IDFM_ID]);

    await admin.delete(`/v3/dashboard/user/${row.id}`);
  });

  it("un admin de territoire ne peut pas modifier un compte hors de son périmètre", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const email = `e2e-foreign-${Date.now()}@example.com`;
    await admin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Foreign",
      email,
      role: "territory.user",
      scopes: [{ territory_id: TERRITORY_LYON_ID, is_default: true }],
    });
    const row = await findUser(admin, email);

    // L'appelant n'a que le territoire 1 ; la cible n'appartient qu'au territoire 2.
    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    const attempt = await territoryAdmin.put("/v3/dashboard/user", {
      id: row.id,
      firstname: "E2E",
      lastname: "Foreign",
      // Reprise de compte : l'adresse sert de clé d'appariement à la connexion ProConnect.
      email: `pirate-${Date.now()}@example.com`,
      role: "territory.user",
      operator_id: null,
      // Le périmètre annoncé est celui de l'appelant : il ne doit pas faire autorité.
      territory_id: TERRITORY_IDFM_ID,
    });
    expect(attempt.status).toBe(404);

    // Le compte cible est intact.
    expect((await findUser(admin, email)).email).toBe(email);

    await admin.delete(`/v3/dashboard/user/${row.id}`);
  });

  it("retirer un compte d'un territoire libère le périmètre sans supprimer le compte", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const email = `e2e-release-${Date.now()}@example.com`;
    await admin.post("/v3/dashboard/user", {
      firstname: "E2E",
      lastname: "Release",
      email,
      role: "territory.user",
      scopes: [
        { territory_id: TERRITORY_IDFM_ID, is_default: true },
        { territory_id: TERRITORY_LYON_ID },
      ],
    });
    const row = await findUser(admin, email);

    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);
    const released = await territoryAdmin.delete<{ outcome: string }>(`/v3/dashboard/user/${row.id}`);
    expect(released.status).toBe(200);
    expect(released.body.outcome).toBe("scope_released");

    const after = await findUser(admin, email);
    expect(after.scopes_count).toBe(1);
    expect(after.scopes[0].territory_id).toBe(TERRITORY_LYON_ID);

    await admin.delete(`/v3/dashboard/user/${after.id}`);
  });
});

describe("Suppression d'un compte connecté", () => {
  // Seuls les comptes seedés peuvent ouvrir une session de test : on supprime le compte
  // multi-périmètre puis on le recrée à l'identique pour les scénarios suivants.
  it("un compte supprimé perd sa session : /auth/me et les routes de données répondent 401", async () => {
    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const row = await findUser(admin, MULTI_EMAIL);

    const b = new API();
    await b.callback(MULTI_EMAIL, MULTI_PASSWORD);
    expect((await b.get("/auth/me")).status).toBe(200);
    expect((await b.get("/v3/dashboard/users")).status).toBe(200);

    try {
      // Le cookie encore présent côté B ne doit plus ouvrir aucune porte.
      expect((await admin.delete(`/v3/dashboard/user/${row.id}`)).status).toBe(200);
      expect((await b.get("/auth/me")).status).toBe(401);
      expect((await b.get("/v3/dashboard/users")).status).toBe(401);
    } finally {
      const restored = await admin.post("/v3/dashboard/user", {
        firstname: "User",
        lastname: "multi-territory",
        email: MULTI_EMAIL,
        role: "territory.admin",
        scopes: [
          { territory_id: TERRITORY_IDFM_ID, is_default: true },
          { territory_id: TERRITORY_LYON_ID },
        ],
      });
      expect(restored.status).toBe(200);
    }
  });
});
