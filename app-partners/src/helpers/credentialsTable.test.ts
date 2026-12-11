import { creatorName, formatAge, formatLastUsed } from "@/helpers/credentialsTable";
import { describe, expect, it } from "vitest";

const now = new Date("2026-12-08T12:00:00Z");
const ago = (ms: number) => new Date(now.getTime() - ms).toISOString();
const MIN = 60_000;
const H = 60 * MIN;

describe("formatAge", () => {
  it("rend « Inconnue » sans date", () => {
    expect(formatAge(null, now)).toBe("Inconnue");
  });

  it("rend « < 1 min » sous la minute", () => {
    expect(formatAge(ago(30_000), now)).toBe("< 1 min");
  });

  it("compte en minutes jusqu'à 59 min", () => {
    expect(formatAge(ago(MIN), now)).toBe("1 min");
    expect(formatAge(ago(59 * MIN), now)).toBe("59 min");
  });

  it("passe en heures à 60 min, jusqu'à 47 h", () => {
    expect(formatAge(ago(60 * MIN), now)).toBe("1 h");
    expect(formatAge(ago(47 * H + 59 * MIN), now)).toBe("47 h");
  });

  it("passe en jours à 48 h", () => {
    expect(formatAge(ago(48 * H), now)).toBe("2 j");
    expect(formatAge(ago(100 * 24 * H), now)).toBe("100 j");
  });

  it("traite une date future (horloge décalée) comme 0", () => {
    expect(formatAge(new Date(now.getTime() + 5 * MIN).toISOString(), now)).toBe("< 1 min");
  });
});

describe("formatLastUsed", () => {
  it("rend « Jamais » sans date", () => {
    expect(formatLastUsed(null, now)).toBe("Jamais");
  });

  it("rend « il y a moins d'1 h » sous l'heure (mesure horaire)", () => {
    expect(formatLastUsed(ago(59 * MIN), now)).toBe("il y a moins d'1 h");
    expect(formatLastUsed(ago(0), now)).toBe("il y a moins d'1 h");
  });

  it("réutilise la durée au-delà", () => {
    expect(formatLastUsed(ago(60 * MIN), now)).toBe("il y a 1 h");
    expect(formatLastUsed(ago(48 * H), now)).toBe("il y a 2 j");
  });

  it("traite une date future comme récente", () => {
    expect(formatLastUsed(new Date(now.getTime() + H).toISOString(), now)).toBe("il y a moins d'1 h");
  });
});

describe("creatorName", () => {
  it("assemble prénom et nom", () => {
    expect(creatorName({ firstname: "Ada", lastname: "Lovelace", rpc_team: false })).toBe("Ada Lovelace");
  });

  it("garde le seul champ renseigné", () => {
    expect(creatorName({ firstname: "Ada", lastname: null, rpc_team: false })).toBe("Ada");
    expect(creatorName({ firstname: null, lastname: "Lovelace", rpc_team: false })).toBe("Lovelace");
  });

  it("rend « Équipe RPC » pour un créateur du registre, sans nom", () => {
    expect(creatorName({ firstname: null, lastname: null, rpc_team: true })).toBe("Équipe RPC");
  });

  it("rend « Inconnu » si null ou vide", () => {
    expect(creatorName(null)).toBe("Inconnu");
    expect(creatorName(undefined)).toBe("Inconnu");
    expect(creatorName({ firstname: null, lastname: null, rpc_team: false })).toBe("Inconnu");
    expect(creatorName({ firstname: " ", lastname: "", rpc_team: false })).toBe("Inconnu");
  });
});
