// @vitest-environment jsdom
import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, test } from "vitest";
import MapTooltip, { deckTooltip } from "./MapTooltip";

afterEach(cleanup);

const content = {
  title: "Liffré – Rennes",
  rows: [
    ["Passagers transportés", 713],
    ["Distance parcourue", "15 355 km"],
  ] as [string, string | number][],
};

describe("Infobulle", () => {
  test("titre puis une ligne libellé / valeur, nombres au format français", () => {
    render(<MapTooltip {...content} />);
    expect(screen.getByText("Liffré – Rennes")).toBeTruthy();
    expect(screen.getAllByRole("term").map((t) => t.textContent)).toEqual(["Passagers transportés", "Distance parcourue"]);
    expect(screen.getAllByRole("definition").map((d) => d.textContent)).toEqual(["713", "15 355 km"]);
  });

  test("valeurs absentes ignorées", () => {
    render(<MapTooltip title="Aire" rows={[["Places", 12], ["Horaires", undefined], ["Type", ""]]} />);
    expect(screen.getAllByRole("term").map((t) => t.textContent)).toEqual(["Places"]);
  });
});

describe("infobulleDeck", () => {
  test("même rendu que l'infobulle des cartes MapLibre", () => {
    const { container } = render(<MapTooltip {...content} />);
    const deck = deckTooltip(content);
    expect(deck.html).toBe(container.innerHTML);
  });

  test("texte échappé : les libellés venus de l'API ne sont jamais interprétés", () => {
    const { html } = deckTooltip({ title: "<img src=x onerror=alert(1)>", rows: [["a & b", "<b>"]] });
    expect(html).not.toContain("<img");
    expect(html).toContain("&lt;img src=x onerror=alert(1)&gt;");
    expect(html).toContain("a &amp; b");
  });

  test("le conteneur de deck.gl garde sa classe deck-tooltip, par laquelle Échap le retrouve", () => {
    expect(deckTooltip(content).className.split(" ")).toContain("deck-tooltip");
  });

  test("le conteneur de deck.gl perd son style sombre par défaut", () => {
    expect(deckTooltip(content).style).toMatchObject({ backgroundColor: "transparent", padding: "0" });
  });
});
