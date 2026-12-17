import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects, assertStringIncludes, assertThrows } from "#/lib/test/assert.ts";
import { ConfigInterfaceResolver } from "#/ilos/common/index.ts";
import type { MailerInterfaceResolver } from "#/pdc/providers/notification/index.ts";
import { SessionRepository } from "#/pdc/services/auth/providers/SessionRepository.ts";
import {
  type InactiveUserToWarn,
  UsersRepositoryInterfaceResolver,
} from "#/pdc/services/dashboard/interfaces/UsersRepositoryInterface.ts";
import { assertMailerConfigured, PurgeInactiveUsersCommand } from "./PurgeInactiveUsersCommand.ts";

const appUrl = "https://partenaire.example.com";

function fakeConfig(): ConfigInterfaceResolver {
  const values: Record<string, unknown> = { app_url: appUrl };
  return { get: (k: string, d?: unknown) => values[k] ?? d } as unknown as ConfigInterfaceResolver;
}

describe("assertMailerConfigured", () => {
  it("throws quand Brevo n'est pas configuré", () => {
    assertThrows(() => assertMailerConfigured({ canSend: () => false } as unknown as MailerInterfaceResolver));
  });
  it("ne throw pas quand le template est envoyable", () => {
    assertMailerConfigured({ canSend: (t: string) => t === "purgeWarning" } as unknown as MailerInterfaceResolver);
  });
});

describe("PurgeInactiveUsersCommand.call", () => {
  function fakeRepository(
    toWarn: InactiveUserToWarn[],
    toDelete: Array<{ _id: number }>,
  ) {
    const marked: number[] = [];
    const deleted: number[] = [];
    const calls: string[] = [];
    const repository = {
      findUsersToWarn: (_inactivity: string) => {
        calls.push("findUsersToWarn");
        return Promise.resolve(toWarn);
      },
      markUserWarned: (id: number) => {
        calls.push("markUserWarned");
        marked.push(id);
        return Promise.resolve();
      },
      findUsersToDelete: (_grace: string) => {
        calls.push("findUsersToDelete");
        return Promise.resolve(toDelete);
      },
      deleteInactiveUsers: (_grace: string) => {
        calls.push("deleteInactiveUsers");
        toDelete.forEach((u) => deleted.push(u._id));
        return Promise.resolve(toDelete);
      },
      deleteUser: ({ id }: { id: number }) => {
        calls.push("deleteUser");
        deleted.push(id);
        return Promise.resolve();
      },
    };
    return { repository: repository as unknown as UsersRepositoryInterfaceResolver, marked, deleted, calls };
  }

  function fakeEmailer(failFor: string[] = []) {
    const sent: { name: string; address: string }[] = [];
    const hrefs: string[] = [];
    const calls: string[] = [];
    const emailer = {
      canSend: () => true,
      send: (n: { to: { email: string; name: string }; params: { login_url: string } }) => {
        calls.push("send");
        if (failFor.some((email) => n.to.email.includes(email))) {
          return Promise.reject(new Error(`envoi échoué pour ${n.to.email}`));
        }
        sent.push({ name: n.to.name, address: n.to.email });
        hrefs.push(n.params.login_url);
        return Promise.resolve();
      },
    };
    return {
      emailer: emailer as unknown as MailerInterfaceResolver,
      sent,
      hrefs,
      calls,
    };
  }

  function fakeSessions(fail = false) {
    const calls: number[][] = [];
    let closed = 0;
    const sessions = {
      destroyByUsers: (ids: number[]) => {
        calls.push(ids);
        return fail ? Promise.reject(new Error("redis down")) : Promise.resolve(ids.length * 2);
      },
      close: () => {
        closed++;
        return Promise.resolve();
      },
    };
    return { sessions: sessions as unknown as SessionRepository, calls, closed: () => closed };
  }

  const options = { inactivity: "12 months", grace: "7 days", dryRun: false };

  it("adresse l'avertissement à l'email du compte, quel que soit le nom saisi", async () => {
    const toWarn: InactiveUserToWarn[] = [
      { _id: 1, email: "u1@example.com", firstname: "Dupont, autre@example.com", lastname: "B" },
    ];
    const { repository } = fakeRepository(toWarn, []);
    const { emailer, sent } = fakeEmailer();
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      fakeSessions().sessions,
    );

    await command.call(options);

    assert.deepStrictEqual(sent, [{ name: "Dupont, autre@example.com B", address: "u1@example.com" }]);
  });

  it("sans --app-url, le lien de reconnexion vient de la config (app_url)", async () => {
    const toWarn: InactiveUserToWarn[] = [{ _id: 1, email: "u1@example.com", firstname: null, lastname: null }];
    const { repository } = fakeRepository(toWarn, []);
    const { emailer, hrefs } = fakeEmailer();
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      fakeSessions().sessions,
    );

    await command.call(options);

    assert.deepStrictEqual(hrefs, [appUrl]);
  });

  it("échoue avant tout envoi quand ni --app-url ni app_url ne sont définis", async () => {
    const toWarn: InactiveUserToWarn[] = [{ _id: 1, email: "u1@example.com", firstname: null, lastname: null }];
    const { repository, calls: repoCalls } = fakeRepository(toWarn, []);
    const { emailer, calls: mailCalls } = fakeEmailer();
    const noUrlConfig = { get: (_k: string, d?: unknown) => d } as unknown as ConfigInterfaceResolver;
    const command = new PurgeInactiveUsersCommand(noUrlConfig, repository, emailer, fakeSessions().sessions);

    await assertRejects(() => command.call(options), Error, "APP_APP_URL");

    assert.deepStrictEqual(mailCalls, []);
    assert.deepStrictEqual(repoCalls, []);
  });

  it("--app-url prime sur la config", async () => {
    const toWarn: InactiveUserToWarn[] = [{ _id: 1, email: "u1@example.com", firstname: null, lastname: null }];
    const { repository } = fakeRepository(toWarn, []);
    const { emailer, hrefs } = fakeEmailer();
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      fakeSessions().sessions,
    );

    await command.call({ ...options, appUrl: "https://autre.example.com" });

    assert.deepStrictEqual(hrefs, ["https://autre.example.com"]);
  });

  it("avertit puis marque, puis supprime (ordre send -> mark -> delete)", async () => {
    const toWarn: InactiveUserToWarn[] = [
      { _id: 1, email: "u1@example.com", firstname: "A", lastname: "B" },
      { _id: 2, email: "u2@example.com", firstname: "C", lastname: "D" },
    ];
    const { repository, marked, deleted } = fakeRepository(toWarn, [{ _id: 42 }]);
    const { emailer, sent } = fakeEmailer();
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      fakeSessions().sessions,
    );

    await command.call(options);

    assert.deepStrictEqual(sent.length, 2);
    assert.deepStrictEqual(marked, [1, 2]);
    assert.deepStrictEqual(deleted, [42]);
  });

  it("isole l'échec d'envoi : l'utilisateur en échec n'est jamais marqué, la boucle continue", async () => {
    const toWarn: InactiveUserToWarn[] = [
      { _id: 1, email: "u1@example.com", firstname: null, lastname: null },
      { _id: 2, email: "u2@example.com", firstname: null, lastname: null },
    ];
    const { repository, marked } = fakeRepository(toWarn, []);
    const { emailer, sent } = fakeEmailer(["u1@example.com"]);
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      fakeSessions().sessions,
    );

    await command.call(options);

    assert.deepStrictEqual(sent, [{ name: "u2@example.com", address: "u2@example.com" }]);
    assert.deepStrictEqual(marked, [2]);
  });

  it("dry-run n'envoie, ne marque, ni ne supprime rien (aperçu via findUsersToDelete, jamais deleteInactiveUsers)", async () => {
    const toWarn: InactiveUserToWarn[] = [
      { _id: 1, email: "u1@example.com", firstname: null, lastname: null },
    ];
    const { repository, marked, deleted, calls } = fakeRepository(toWarn, [{ _id: 42 }]);
    const { emailer, sent } = fakeEmailer();
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      fakeSessions().sessions,
    );

    await command.call({ ...options, dryRun: true });

    assert.deepStrictEqual(sent.length, 0);
    assert.deepStrictEqual(marked.length, 0);
    assert.deepStrictEqual(deleted.length, 0);
    assert.deepStrictEqual(calls.includes("findUsersToDelete"), true);
    assert.deepStrictEqual(calls.includes("deleteInactiveUsers"), false);
  });

  it("run réel : suppression atomique via deleteInactiveUsers (jamais SELECT+deleteUser, anti-course)", async () => {
    const { repository, deleted, calls } = fakeRepository([], [{ _id: 42 }, { _id: 43 }]);
    const { emailer } = fakeEmailer();
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      fakeSessions().sessions,
    );

    await command.call(options);

    assert.deepStrictEqual(deleted, [42, 43]);
    assert.deepStrictEqual(calls.includes("deleteInactiveUsers"), true);
    // pas de fenêtre SELECT->DELETE : ni findUsersToDelete ni deleteUser en run réel
    assert.deepStrictEqual(calls.includes("findUsersToDelete"), false);
    assert.deepStrictEqual(calls.includes("deleteUser"), false);
  });

  it("purge les sessions des comptes supprimés en un seul appel, puis ferme Redis", async () => {
    const { repository } = fakeRepository([], [{ _id: 42 }, { _id: 43 }, { _id: 44 }]);
    const { emailer } = fakeEmailer();
    const { sessions, calls, closed } = fakeSessions();
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      sessions,
    );

    const result = await command.call(options);

    assert.deepStrictEqual(calls, [[42, 43, 44]]);
    assert.deepStrictEqual(closed(), 1);
    assertStringIncludes(result, "sessions=6");
  });

  it("rien à supprimer : liste vide transmise, Redis fermé", async () => {
    const { repository } = fakeRepository([], []);
    const { emailer } = fakeEmailer();
    const { sessions, calls, closed } = fakeSessions();
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      sessions,
    );

    await command.call(options);

    assert.deepStrictEqual(calls, [[]]);
    assert.deepStrictEqual(closed(), 1);
  });

  it("une erreur Redis n'empêche ni le done ni la fermeture", async () => {
    const { repository } = fakeRepository([], [{ _id: 42 }]);
    const { emailer } = fakeEmailer();
    const { sessions, closed } = fakeSessions(true);
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      sessions,
    );

    const result = await command.call(options);

    assertStringIncludes(result, "deleted=1");
    assertStringIncludes(result, "sessions=0");
    assert.deepStrictEqual(closed(), 1);
  });

  it("dry-run ne ferme aucune session", async () => {
    const { repository } = fakeRepository([], [{ _id: 42 }]);
    const { emailer } = fakeEmailer();
    const { sessions, calls, closed } = fakeSessions();
    const command = new PurgeInactiveUsersCommand(
      fakeConfig(),
      repository,
      emailer,
      sessions,
    );

    await command.call({ ...options, dryRun: true });

    assert.deepStrictEqual(calls, []);
    assert.deepStrictEqual(closed(), 0);
  });

  it("le garde-fou stoppe avant tout traitement quand Brevo absent", async () => {
    const { repository, calls: repoCalls } = fakeRepository(
      [{ _id: 1, email: "u1@example.com", firstname: null, lastname: null }],
      [{ _id: 42 }],
    );
    const { emailer, calls: emailerCalls } = fakeEmailer();
    const unconfigured = { ...emailer, canSend: () => false } as unknown as MailerInterfaceResolver;
    const command = new PurgeInactiveUsersCommand(fakeConfig(), repository, unconfigured, fakeSessions().sessions);

    await assertRejects(() => command.call(options));

    assert.deepStrictEqual(repoCalls.length, 0);
    assert.deepStrictEqual(emailerCalls.length, 0);
  });
});
