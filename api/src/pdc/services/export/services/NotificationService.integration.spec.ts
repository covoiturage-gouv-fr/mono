import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Export, ExportStatus } from "../models/Export.ts";
import { NotificationService } from "./NotificationService.ts";

/**
 * NotificationService now emails the export CREATOR, resolved from the
 * UserRepository via `created_by` (the multi-recipient feature was removed).
 */
describe("NotificationService", () => {
  const creator = { _id: 42, email: "u@test.fr", fullname: "U Ser" };

  function makeService(sent: { to: unknown; data?: { action_href?: string } }[]) {
    const emailer = {
      init: async () => {},
      destroy: async () => {},
      send: async (notification: { to: unknown }) => {
        sent.push(notification);
      },
    };
    const userRepository = {
      find: async (_id: number) => (_id === creator._id ? creator : null),
    };
    const config = {
      get: (k: string) => ({ app_url: "https://partenaire.example.com" })[k],
    };
    return new NotificationService(
      {} as never,
      userRepository as never,
      emailer as never,
      config as never,
    );
  }

  function makeExport(): Export {
    return Export.fromJSON({
      _id: 1,
      uuid: "abc",
      target: "operator",
      status: ExportStatus.RUNNING,
      created_by: creator._id,
      filename: "export.csv",
      file_size: 0,
      params: {},
      error: "boom",
    });
  }

  it("emails the export creator on success", async () => {
    const sent: { to: unknown; data?: { action_href?: string } }[] = [];
    const service = makeService(sent);

    await service.success(makeExport());

    assert.deepStrictEqual(sent.length, 1);
    assert.deepStrictEqual(sent[0].to, { name: "U Ser", address: "u@test.fr" });
    assert.deepStrictEqual(sent[0].data?.action_href, "https://partenaire.example.com/activite/export/");
  });

  it("emails the export creator on error", async () => {
    const sent: { to: unknown }[] = [];
    const service = makeService(sent);

    await service.error(makeExport());

    assert.deepStrictEqual(sent.length, 1);
    assert.deepStrictEqual(sent[0].to, { name: "U Ser", address: "u@test.fr" });
  });
});
