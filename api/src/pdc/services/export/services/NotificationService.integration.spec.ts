import assert from "node:assert/strict";
import { describe, it } from "node:test";
import type { MailMessage } from "#/pdc/providers/notification/index.ts";
import { Export, ExportStatus } from "../models/Export.ts";
import { NotificationService } from "./NotificationService.ts";

/**
 * NotificationService now emails the export CREATOR, resolved from the
 * UserRepository via `created_by` (the multi-recipient feature was removed).
 */
describe("NotificationService", () => {
  const creator = { _id: 42, email: "u@test.fr", fullname: "U Ser" };

  function makeService(sent: MailMessage[]) {
    const mailer = {
      canSend: () => true,
      send: async (message: MailMessage) => {
        sent.push(message);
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
      mailer as never,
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
    const sent: MailMessage[] = [];
    await makeService(sent).success(makeExport());

    assert.deepStrictEqual(sent, [{
      template: "exportSuccess",
      to: { email: "u@test.fr", name: "U Ser" },
      params: { fullname: "U Ser", exports_url: "https://partenaire.example.com/activite/export/" },
    }]);
  });

  it("emails the export creator on error", async () => {
    const sent: MailMessage[] = [];
    await makeService(sent).error(makeExport());

    assert.deepStrictEqual(sent.length, 1);
    assert.deepStrictEqual(sent[0].template, "exportError");
    assert.deepStrictEqual(sent[0].to, { email: "u@test.fr", name: "U Ser" });
  });

  it("notifies the support with the export details", async () => {
    const sent: MailMessage[] = [];
    await makeService(sent).support(makeExport());

    assert.deepStrictEqual(sent[0].template, "exportSupport");
    assert.deepStrictEqual(sent[0].params, {
      export_id: 1,
      uuid: "abc",
      target: "operator",
      status: ExportStatus.RUNNING,
      error: "boom",
    });
  });
});
