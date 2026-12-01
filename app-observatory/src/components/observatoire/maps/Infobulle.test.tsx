// @vitest-environment jsdom
import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, test } from "vitest";
import Infobulle, { infobulleDeck } from "./Infobulle";

afterEach(cleanup);

const contenu = {
  titre: "Liffré – Rennes",
  lignes: [
    ["Passagers transportés", 713],
    ["Distance parcourue", "15 355 km"],
  ] as [string, string | number][],
};

describe("Infobulle", () => {
  test("titre puis une ligne libellé / valeur, nombres au format français", () => {
    render(<Infobulle {...contenu} />);
    expect(screen.getByText("Liffré – Rennes")).toBeTruthy();
    expect(screen.getAllByRole("term").map((t) => t.textContent)).toEqual(["Passagers transportés", "Distance parcourue"]);
    expect(screen.getAllByRole("definition").map((d) => d.textContent)).toEqual(["713", "15 355 km"]);
  });

  test("valeurs absentes ignorées", () => {
    render(<Infobulle titre="Aire" lignes={[["Places", 12], ["Horaires", undefined], ["Type", ""]]} />);
    expect(screen.getAllByRole("term").map((t) => t.textContent)).toEqual(["Places"]);
  });
});

describe("infobulleDeck", () => {
  test("même rendu que l'infobulle des cartes MapLibre", () => {
    const { container } = render(<Infobulle {...contenu} />);
    const deck = infobulleDeck(contenu);
    expect(deck.html).toBe(container.innerHTML);
  });

  test("texte échappé : les libellés venus de l'API ne sont jamais interprétés", () => {
    const { html } = infobulleDeck({ titre: "<img src=x onerror=alert(1)>", lignes: [["a & b", "<b>"]] });
    expect(html).not.toContain("<img");
    expect(html).toContain("&lt;img src=x onerror=alert(1)&gt;");
    expect(html).toContain("a &amp; b");
  });

  test("le conteneur de deck.gl garde sa classe deck-tooltip, par laquelle Échap le retrouve", () => {
    expect(infobulleDeck(contenu).className.split(" ")).toContain("deck-tooltip");
  });

  test("le conteneur de deck.gl perd son style sombre par défaut", () => {
    expect(infobulleDeck(contenu).style).toMatchObject({ backgroundColor: "transparent", padding: "0" });
  });
});
