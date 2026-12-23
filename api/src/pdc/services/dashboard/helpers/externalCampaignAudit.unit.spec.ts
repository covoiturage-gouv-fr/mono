import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { stub } from "@/lib/test/mock.ts";
import { logger } from "@/lib/logger/index.ts";
import { logExternalCampaignEvent } from "./externalCampaignAudit.ts";

describe("logExternalCampaignEvent", () => {
  const log = (...args: Parameters<typeof logExternalCampaignEvent>) => {
    const lines: string[] = [];
    using _ = stub(logger, "info", ((line: string) => void lines.push(line)) as never);
    logExternalCampaignEvent(...args);
    return lines;
  };

  it("écrit une ligne structurée avec identifiants et statuts, sans contenu libre", () => {
    const lines = log(
      "update",
      { call: { user: { role: "operator.admin", firstname: "Jeanne", email: "j@example.org" } } },
      { user_id: 9, operator_id: 3, territory_id: null },
      "8a9d2da9-39e3-4db7-be8e-12b4d2179fda",
      { before: "validated", after: "draft" },
    );
    assert.deepStrictEqual(lines, [
      "[external_campaign] event uuid=8a9d2da9-39e3-4db7-be8e-12b4d2179fda action=update user_id=9 operator_id=3 role=operator.admin status_before=validated status_after=draft",
    ]);
  });

  it("omet l'utilisateur d'une clé d'API et le statut avant d'une création", () => {
    const lines = log(
      "create",
      { call: { user: { role: "operator.application" } } },
      { user_id: null, operator_id: 3, territory_id: null },
      "u",
      { after: "draft" },
    );
    assert.deepStrictEqual(lines, [
      "[external_campaign] event uuid=u action=create operator_id=3 role=operator.application status_after=draft",
    ]);
  });
});
