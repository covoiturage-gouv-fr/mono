import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertStringIncludes } from "@/lib/test/assert.ts";
import { InactiveUserDeletionWarningNotification } from "./InactiveUserDeletionWarningNotification.ts";

describe("InactiveUserDeletionWarningNotification", () => {
  it("porte le sujet, le CTA et le lien de reconnexion", () => {
    const n = new InactiveUserDeletionWarningNotification("Jane Doe <jane@example.com>", {
      fullname: "Jane Doe",
      action_href: "https://partenaire.covoiturage.beta.gouv.fr",
    });
    assert.deepStrictEqual(
      (n.constructor as typeof InactiveUserDeletionWarningNotification).subject,
      "Votre compte Registre de preuve de covoiturage va être supprimé",
    );
    assert.deepStrictEqual(n.to, "Jane Doe <jane@example.com>");
    assert.deepStrictEqual(n.data.action_message, "Je me connecte au RPC");
    assert.deepStrictEqual(n.data.action_href, "https://partenaire.covoiturage.beta.gouv.fr");
    assertStringIncludes(n.data.message_text ?? "", "RGPD");
    assertStringIncludes(n.data.message_text ?? "", "7 jours");
  });
});
