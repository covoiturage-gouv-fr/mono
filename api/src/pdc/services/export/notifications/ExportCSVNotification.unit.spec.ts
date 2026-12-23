import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertStringIncludes } from "@/lib/test/assert.ts";
import { ExportCSVNotification, exportsUrl } from "./ExportCSVNotification.ts";

describe("ExportCSVNotification", () => {
  it("construit l'URL des exports à partir de l'URL du front", () => {
    assert.deepStrictEqual(
      exportsUrl("https://partenaire.example.com"),
      "https://partenaire.example.com/activite/export/",
    );
    assert.deepStrictEqual(exportsUrl("http://localhost:4200/"), "http://localhost:4200/activite/export/");
  });

  it("le bouton et le texte suivent l'URL injectée", () => {
    const notification = new ExportCSVNotification("U <u@example.com>", { fullname: "U" }, "https://demo.example.com");

    assert.deepStrictEqual(notification.data.action_href, "https://demo.example.com/activite/export/");
    assertStringIncludes(notification.data.message_text ?? "", "https://demo.example.com/activite/export/");
  });
});
