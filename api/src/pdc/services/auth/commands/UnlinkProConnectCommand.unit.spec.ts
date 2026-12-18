import assert from "node:assert/strict";
import { describe, it, mock } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { logger } from "#/lib/logger/index.ts";
import type { UserRepository } from "#/pdc/services/auth/providers/UserRepository.ts";
import { UnlinkProConnectCommand } from "./UnlinkProConnectCommand.ts";

function makeCommand(ids: number[]) {
  const calls: string[] = [];
  const repository = {
    unlinkProConnect: (email: string) => {
      calls.push(email);
      return Promise.resolve(ids);
    },
  } as unknown as UserRepository;
  return { command: new UnlinkProConnectCommand(repository), calls };
}

describe("UnlinkProConnectCommand", () => {
  it("délie le compte et journalise un audit sans e-mail", async (t) => {
    const lines: string[] = [];
    mock.method(logger, "info", (msg: unknown) => lines.push(String(msg)));
    t.after(() => mock.restoreAll());
    const { command, calls } = makeCommand([12]);

    const out = await command.call({ email: "jean@example.com" });

    assert.deepStrictEqual(calls, ["jean@example.com"]);
    assert.match(out, /12/);
    const audit = lines.find((l) => l.startsWith("[audit] auth:proconnect_unlink"));
    assert.ok(audit, lines.join("\n"));
    assert.match(audit, /user_id=12/);
    assert.doesNotMatch(audit, /@/);
  });

  it("échoue quand aucun compte ne correspond", async () => {
    const { command } = makeCommand([]);
    await assertRejects(() => command.call({ email: "inconnu@example.com" }), Error, "aucun compte");
  });

  it("échoue sans e-mail", async () => {
    const { command, calls } = makeCommand([1]);
    await assertRejects(() => command.call({ email: " " }), Error, "--email");
    assert.deepStrictEqual(calls, []);
  });
});
