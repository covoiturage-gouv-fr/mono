import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { stub } from "#/lib/test/mock.ts";
import { logger } from "#/lib/logger/index.ts";
import { credentialsActor, logCredentialsEvent } from "./credentialsAudit.ts";

describe("logCredentialsEvent", () => {
  const log = (...args: Parameters<typeof logCredentialsEvent>) => {
    const lines: string[] = [];
    using _info = stub(logger, "info", ((line: string) => void lines.push(`info ${line}`)) as never);
    using _warn = stub(logger, "warn", ((line: string) => void lines.push(`warn ${line}`)) as never);
    logCredentialsEvent(...args);
    return lines;
  };

  it("écrit une ligne de création avec la référence courte de la clé", () => {
    const lines = log({
      action: "create",
      outcome: "success",
      operator_id: 7,
      key: "1a2b3c4d-aaaa-bbbb-cccc-1234567890ab",
      actor: { user_id: 9, role: "operator.admin" },
    });
    assert.deepStrictEqual(lines, [
      "info [credentials] event action=create outcome=success operator_id=7 key=1a2b3c4d user_id=9 role=operator.admin",
    ]);
  });

  it("écrit un échec de suppression en warn avec motif et code d'erreur", () => {
    const lines = log({
      action: "delete",
      outcome: "failure",
      operator_id: 7,
      key: "1a2b3c4d-aaaa",
      actor: { role: "registry.admin" },
      reason: "operator_deleted",
      error: "Error",
      remaining: 2,
    });
    assert.deepStrictEqual(lines, [
      "warn [credentials] event action=delete outcome=failure operator_id=7 key=1a2b3c4d role=registry.admin reason=operator_deleted error=Error remaining=2",
    ]);
  });

  it("omet la clé d'un refus de création", () => {
    const [line] = log({ action: "create", outcome: "failure", operator_id: 7, actor: {}, error: "ConflictException" });
    assert.deepStrictEqual(
      line,
      "warn [credentials] event action=create outcome=failure operator_id=7 error=ConflictException",
    );
  });
});

describe("credentialsActor", () => {
  it("lit l'identifiant et le rôle de l'appelant", () => {
    assert.deepStrictEqual(credentialsActor({ call: { user: { _id: 9, role: "operator.admin", firstname: "Ada" } } }), {
      user_id: 9,
      role: "operator.admin",
    });
    assert.deepStrictEqual(credentialsActor({}), { user_id: undefined, role: undefined });
  });
});
