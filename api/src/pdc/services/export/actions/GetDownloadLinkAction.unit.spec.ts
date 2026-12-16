import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { type ContextType, ForbiddenException, NotFoundException } from "#/ilos/common/index.ts";
import { ExportStatus } from "../models/Export.ts";
import { GetDownloadLinkAction } from "./GetDownloadLinkAction.ts";

const ctx = (user: Record<string, unknown>): ContextType => ({
  call: { user },
  channel: { service: "proxy" },
});

function setup(stored: { created_by: number; status: ExportStatus; filename: string | null }) {
  const signed: string[] = [];
  const repository = {
    // le dépôt ne rend l'export qu'à son auteur
    get: (_id: number, userId: number) => Promise.resolve(userId === stored.created_by ? stored : undefined),
  };
  const storage = {
    getOneTimeSignedUrl: (filename: string) => {
      signed.push(filename);
      return Promise.resolve(`https://storage/${filename}`);
    },
  };
  // deno-lint-ignore no-explicit-any
  const action = new GetDownloadLinkAction(storage as any, repository as any);
  // deno-lint-ignore no-explicit-any
  const call = (context: ContextType) => (action as any).handle({ id: 1 }, context);
  return { call, signed };
}

describe("export: lien de téléchargement", () => {
  const done = { created_by: 42, status: ExportStatus.SUCCESS, filename: "export.csv" };

  it("signe le fichier d'un export terminé de l'utilisateur", async () => {
    const { call, signed } = setup(done);
    assert.deepStrictEqual(await call(ctx({ _id: 42 })), { url: "https://storage/export.csv" });
    assert.deepStrictEqual(signed, ["export.csv"]);
  });

  it("404 pour l'export d'un autre utilisateur", async () => {
    const { call, signed } = setup(done);
    await assertRejects(() => call(ctx({ _id: 7 })), NotFoundException);
    assert.deepStrictEqual(signed.length, 0);
  });

  it("403 sans session utilisateur", async () => {
    const { call } = setup(done);
    await assertRejects(() => call(ctx({ role: "operator.application", operator_id: 3 })), ForbiddenException);
  });

  it("404 pour un export non terminé", async () => {
    for (const status of Object.values(ExportStatus).filter((s) => s !== ExportStatus.SUCCESS)) {
      const { call, signed } = setup({ ...done, status, filename: null });
      await assertRejects(() => call(ctx({ _id: 42 })), NotFoundException);
      assert.deepStrictEqual(signed.length, 0);
    }
  });
});
