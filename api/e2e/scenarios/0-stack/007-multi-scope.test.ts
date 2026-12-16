import assert from "node:assert/strict";
import { describe, it } from "node:test";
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
    assert.strictEqual(user.role, "territory.admin");
    assert.deepStrictEqual(user.scopes.map((s) => s.territory_id).sort(), [TERRITORY_IDFM_ID, TERRITORY_LYON_ID]);
    // Le contexte actif est un des périmètres accordés (lequel dépend du défaut en base).
    assert.strictEqual(user.scopes.some((s) => s.territory_id === user.territory_id), true);
    // Le libellé et le SIRET viennent des tables territoire/entreprise, pas d'un identifiant brut.
    assert.strictEqual(user.scopes.every((s) => typeof s.label === "string" && s.label.length > 0), true);
    assert.strictEqual(new Set(user.scopes.map((s) => s.siret)).size, 2);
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
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.territory_id, target);
    assert.strictEqual(res.body.label.length > 0, true);

    const user = await me(http);
    assert.strictEqual(user.territory_id, target);
    assert.strictEqual(user.operator_id, null);
  });

  it("refuse un périmètre non accordé (403)", async () => {
    const http = new API();
    await http.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);

    const res = await http.post("/auth/context", { territory_id: TERRITORY_LYON_ID });
    assert.strictEqual(res.status, 403);

    // La session reste sur le périmètre d'origine après un refus.
    assert.strictEqual((await me(http)).territory_id, TERRITORY_IDFM_ID);
  });

  it("refuse la bascule à un compte opérateur (403)", async () => {
    const http = new API();
    await http.callback(OPERATOR_EMAIL, OPERATOR_PASSWORD);

    const res = await http.post("/auth/context", { territory_id: TERRITORY_IDFM_ID });
    assert.strictEqual(res.status, 403);
  });

  it("refuse un territory_id invalide (400)", async () => {
    const http = new API();
    await http.callback(MULTI_EMAIL, MULTI_PASSWORD);

    assert.strictEqual((await http.post("/auth/context", { territory_id: 0 })).status, 400);
    assert.strictEqual((await http.post("/auth/context", { territory_id: "1" })).status, 400);
    assert.strictEqual((await http.post("/auth/context", {})).status, 400);
  });

  it("refuse la bascule sans session (401)", async () => {
    const http = new API();
    const res = await http.post("/auth/context", { territory_id: TERRITORY_IDFM_ID });
    assert.strictEqual(res.status, 401);
  });
});

describe("Multi-périmètre : administration des utilisateurs", () => {
  it("la liste expose les périmètres et leur nombre", async () => {
    const http = new API();
    await http.callback(ADMIN_EMAIL, ADMIN_PASSWORD);

    const row = await findUser(http, MULTI_EMAIL);
    assert.strictEqual(row.scopes_count, 2);
    assert.strictEqual(row.scopes.filter((s) => s.is_default).length, 1);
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
    assert.strictEqual(created.status, 200);

    let row = await findUser(http, email);
    assert.strictEqual(row.scopes_count, 2);
    assert.strictEqual(row.territory_id, TERRITORY_IDFM_ID);
    assert.strictEqual(row.login_siret, "13002526500013");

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
    assert.strictEqual(updated.status, 200);

    row = await findUser(http, email);
    assert.strictEqual(row.territory_id, TERRITORY_LYON_ID);
    assert.strictEqual(row.scopes_count, 2);

    // Nettoyage : suppression complète du compte.
    assert.strictEqual((await http.delete(`/v3/dashboard/user/${row.id}`)).status, 200);
  });

  it("la liste masque périmètres et SIRET de connexion sans la permission", async () => {
    const territoryAdmin = new API();
    await territoryAdmin.callback(TERRITORY_EMAIL, TERRITORY_PASSWORD);

    const row = await findUser(territoryAdmin, MULTI_EMAIL);
    // Le compteur reste (il porte les libellés de suppression), le détail disparaît.
    assert.strictEqual(row.scopes_count, 2);
    assert.deepStrictEqual(row.scopes, []);
    assert.strictEqual(row.login_siret, undefined);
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
    assert.strictEqual(
      (await territoryAdmin.put("/v3/dashboard/user", {
        ...body,
        scopes: [{ territory_id: TERRITORY_LYON_ID }],
      })).status,
      403,
    );

    assert.strictEqual(
      (await territoryAdmin.put("/v3/dashboard/user", {
        ...body,
        scopes: [{ territory_id: TERRITORY_IDFM_ID, is_default: true }],
      })).status,
      403,
    );

    assert.strictEqual(
      (await territoryAdmin.put("/v3/dashboard/user", { ...body, login_siret: "13002526500013" })).status,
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
    assert.strictEqual(updated.status, 200);

    // Le SIRET de connexion survit : sinon le compte ne pourrait plus s'authentifier.
    const after = await findUser(admin, email);
    assert.strictEqual(after.login_siret, "13002526500013");
    assert.strictEqual(after.scopes_count, 1);
    assert.strictEqual(after.operator_id, null);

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
    assert.strictEqual(updated.status, 200);
    assert.strictEqual((await findUser(admin, email)).scopes_count, 2);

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
    assert.strictEqual(attempt.status, 403);
    assert.strictEqual((await findUser(admin, email)).scopes_count, 2);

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
    assert.strictEqual(created.status, 403);

    const updated = await territoryAdmin.put("/v3/dashboard/user", {
      id: row.id,
      firstname: "E2E",
      lastname: "Family",
      email,
      role: "operator.user",
    });
    assert.strictEqual(updated.status, 403);
    assert.strictEqual((await findUser(admin, email)).role, "territory.user");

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
    assert.strictEqual((await admin.post("/v3/dashboard/user", { ...body, email: first })).status, 200);
    assert.strictEqual((await admin.post("/v3/dashboard/user", { ...body, email: second })).status, 200);

    // Casse différente : l'e-mail est normalisé en minuscules avant comparaison.
    assert.strictEqual((await admin.post("/v3/dashboard/user", { ...body, email: first.toUpperCase() })).status, 409);

    const target = await findUser(admin, second);
    assert.strictEqual((await admin.put("/v3/dashboard/user", { ...body, id: target.id, email: first })).status, 409);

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
    assert.strictEqual(foreign.status, 403);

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
    assert.strictEqual(created.status, 200);

    const admin = new API();
    await admin.callback(ADMIN_EMAIL, ADMIN_PASSWORD);
    const row = await findUser(admin, email);
    assert.strictEqual(row.operator_id, null);
    assert.deepStrictEqual(row.scopes.map((sc) => sc.territory_id), [TERRITORY_IDFM_ID]);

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
    assert.strictEqual(attempt.status, 404);

    // Le compte cible est intact.
    assert.strictEqual((await findUser(admin, email)).email, email);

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
    assert.strictEqual(released.status, 200);
    assert.strictEqual(released.body.outcome, "scope_released");

    const after = await findUser(admin, email);
    assert.strictEqual(after.scopes_count, 1);
    assert.strictEqual(after.scopes[0].territory_id, TERRITORY_LYON_ID);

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
    assert.strictEqual((await b.get("/auth/me")).status, 200);
    assert.strictEqual((await b.get("/v3/dashboard/users")).status, 200);

    try {
      // Le cookie encore présent côté B ne doit plus ouvrir aucune porte.
      assert.strictEqual((await admin.delete(`/v3/dashboard/user/${row.id}`)).status, 200);
      assert.strictEqual((await b.get("/auth/me")).status, 401);
      assert.strictEqual((await b.get("/v3/dashboard/users")).status, 401);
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
      assert.strictEqual(restored.status, 200);
    }
  });
});
