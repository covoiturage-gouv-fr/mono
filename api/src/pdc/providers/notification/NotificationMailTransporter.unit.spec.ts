import { assert, assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import mjml2html from "dep:mjml";
import { HandlebarsTemplateProvider } from "@/pdc/providers/template/index.ts";
import { DefaultNotification } from "./index.ts";
import { DefaultMJMLTemplate } from "./templates/DefaultNotification.ts";

describe("mail transporter MJML rendering", () => {
  it("should render the real MJML template without errors", async () => {
    const templateProvider = new HandlebarsTemplateProvider();
    templateProvider.init();
    const { data } = new DefaultNotification("toto <toto@example.com>", {
      title: "Titre de test",
      fullname: "Jean Dupont",
      message_text: "Tout va bien.",
      action_href: "https://example.com/action",
      action_message: "Cliquez ici",
    });

    const { html, errors } = await mjml2html(templateProvider.render(new DefaultMJMLTemplate(data)));

    assertEquals(errors, []);
    for (const expected of ["Titre de test", "Jean Dupont", "Tout va bien.", "https://example.com/action"]) {
      assert(html.includes(expected), `missing "${expected}"`);
    }
  });
});
