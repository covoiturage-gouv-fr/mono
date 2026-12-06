import { descriptiveSheetUrlError } from "@/helpers/descriptiveSheetUrl";
import { describe, expect, it } from "vitest";

describe("descriptiveSheetUrlError", () => {
  it("explique une adresse refusée", () => {
    expect(descriptiveSheetUrlError(400, ["descriptive_sheet_url : Expected a string"])).toBe(
      "Adresse invalide : saisissez une URL commençant par https://",
    );
  });

  it("explique le défaut de droits", () => {
    expect(descriptiveSheetUrlError(403, "Forbidden")).toBe("Vous n'avez pas les droits pour modifier cette campagne.");
  });

  it("laisse le message commun pour les autres statuts", () => {
    expect(descriptiveSheetUrlError(404, undefined)).toBe("Élément introuvable.");
  });
});
