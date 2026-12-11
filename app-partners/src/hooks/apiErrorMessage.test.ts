import { apiErrorMessage, VALIDATION_FALLBACK } from "@/hooks/useApi";
import { describe, expect, it } from "vitest";

const FORBIDDEN = "Vous n'avez pas les droits nécessaires pour cette action.";
const DATES = "La date de début doit précéder la date de fin";

describe("apiErrorMessage, corps en chaîne nue", () => {
  it("traduit les dates inversées, en anglais comme en français", () => {
    expect(apiErrorMessage(400, "Start should be before end")).toBe(DATES);
    expect(apiErrorMessage(400, "La date de début doit précéder la date de fin")).toBe(DATES);
  });

  it("relaie un message listé sur 400, 422 et 403", () => {
    expect(apiErrorMessage(403, "Export limité à votre territoire")).toBe("Export limité à votre territoire");
    expect(apiErrorMessage(403, "Export impossible sans opérateur rattaché")).toBe(
      "Export impossible sans opérateur rattaché",
    );
    expect(apiErrorMessage(400, "Un territoire est requis pour ce rôle")).toBe("Un territoire est requis pour ce rôle");
    expect(apiErrorMessage(422, "Fuseau horaire non pris en charge")).toBe("Fuseau horaire non pris en charge");
    expect(apiErrorMessage(403, "Compte rattaché à un autre périmètre")).toBe("Compte rattaché à un autre périmètre");
  });

  it("ne relaie pas un message français inconnu, ni un message listé avec un suffixe", () => {
    expect(apiErrorMessage(403, "Vous ne pouvez pas modifier ce territoire.")).toBe(FORBIDDEN);
    expect(apiErrorMessage(400, "Le périmètre est invalide")).toBe(VALIDATION_FALLBACK);
    expect(apiErrorMessage(400, "Un territoire est requis pour ce rôle (id 3)")).toBe(VALIDATION_FALLBACK);
  });

  it("ne change rien pour les autres statuts", () => {
    expect(apiErrorMessage(404, "Le truc est introuvable")).toBe("Élément introuvable.");
    expect(apiErrorMessage(409, "Un compte existe déjà avec cet e-mail")).toBe(
      "Cet élément existe déjà ou est en conflit avec un autre.",
    );
    expect(apiErrorMessage(500, "Le truc a planté")).toBe("Une erreur technique est survenue. Réessayez plus tard.");
    expect(apiErrorMessage(401, "Le truc")).toBe("Votre session a expiré, reconnectez-vous.");
  });

  it("garde les violations en tableau", () => {
    expect(
      apiErrorMessage(400, [
        "firstname : Expected a string with a length between 0 and 256 but received one with a length of 300",
      ]),
    ).toBe("Prénom : 256 caractères maximum");
  });
});
