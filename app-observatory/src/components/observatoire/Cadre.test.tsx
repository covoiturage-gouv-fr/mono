// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, test, vi } from "vitest";
import { FeatureCollection } from "geojson";
import Cadre from "./Cadre";

const download = vi.fn<(...args: unknown[]) => void>();
vi.mock("@/helpers/map", () => ({
  downloadData: (...args: unknown[]) => {
    download(...args);
  },
}));

afterEach(cleanup);

const tableau = {
  headers: ["Heure", "Trajets"],
  rows: [
    ["7 h", 1217],
    ["8 h", 980],
  ],
};

describe("Cadre", () => {
  test("titre de niveau 3 qui nomme la section", () => {
    render(<Cadre title="Répartition horaire">contenu</Cadre>);
    expect(screen.getByRole("heading", { level: 3, name: "Répartition horaire" })).toBeTruthy();
    expect(screen.getByRole("region", { name: "Répartition horaire" })).toBeTruthy();
  });

  test("tableau masqué, déplié par le bouton, légendé par le titre", () => {
    render(
      <Cadre title="Répartition horaire" tableau={tableau}>
        graphique
      </Cadre>,
    );
    const bouton = screen.getByRole("button", { name: "Voir les données en tableau" });
    expect(bouton.getAttribute("aria-expanded")).toBe("false");
    expect(screen.queryByRole("table")).toBeNull();

    fireEvent.click(bouton);
    expect(bouton.getAttribute("aria-expanded")).toBe("true");
    expect(bouton.textContent).toBe("Masquer le tableau");
    const table = screen.getByRole("table", { name: "Répartition horaire" });
    expect(screen.getAllByRole("columnheader").map((th) => th.textContent)).toEqual(["Heure", "Trajets"]);
    expect(screen.getAllByRole("rowheader").map((th) => th.textContent)).toEqual(["7 h", "8 h"]);
    expect(table.textContent).toContain("1 217");
  });

  test("tableau replié : absent du DOM, calculé seulement au dépliage", () => {
    const calcul = vi.fn(() => tableau);
    const { container } = render(
      <Cadre title="Flux" tableau={calcul}>
        carte
      </Cadre>,
    );
    expect(container.querySelector("table")).toBeNull();
    expect(calcul).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole("button", { name: "Voir les données en tableau" }));
    expect(screen.getByRole("table", { name: "Flux" })).toBeTruthy();
    expect(calcul).toHaveBeenCalledTimes(1);
  });

  const lignes = (n: number) => ({
    headers: ["Trajet", "Passagers"],
    rows: Array.from({ length: n }, (_, i) => [`T${i + 1}`, i]),
  });
  const entetesDeLigne = () => screen.getAllByRole("rowheader").map((th) => th.textContent);

  test("tableau paginé par 20 lignes, toutes les lignes consultables", () => {
    render(
      <Cadre title="Flux" tableau={lignes(45)}>
        carte
      </Cadre>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Voir les données en tableau" }));
    expect(entetesDeLigne()).toHaveLength(20);
    expect(entetesDeLigne()[0]).toBe("T1");
    expect(screen.getByText("Page 1 sur 3")).toBeTruthy();
    expect(screen.getByRole<HTMLButtonElement>("button", { name: "Page précédente" }).disabled).toBe(true);

    fireEvent.click(screen.getByRole("button", { name: "Page suivante" }));
    expect(entetesDeLigne()[0]).toBe("T21");

    fireEvent.click(screen.getByRole("button", { name: "Dernière page" }));
    expect(entetesDeLigne()).toEqual(["T41", "T42", "T43", "T44", "T45"]);
    expect(screen.getByRole<HTMLButtonElement>("button", { name: "Page suivante" }).disabled).toBe(true);

    fireEvent.click(screen.getByRole("button", { name: "Première page" }));
    expect(entetesDeLigne()[0]).toBe("T1");
  });

  test("une seule page : pas de pagination", () => {
    render(<Cadre title="Flux" tableau={lignes(20)}>carte</Cadre>);
    fireEvent.click(screen.getByRole("button", { name: "Voir les données en tableau" }));
    expect(screen.queryByRole("navigation", { name: /Pagination/ })).toBeNull();
  });

  test("boutons sous le tableau : téléchargement sans remonter", () => {
    render(
      <Cadre title="Flux" tableau={lignes(45)} download={{ data: [], filename: "flux" }}>
        carte
      </Cadre>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Voir les données en tableau" }));
    const table = screen.getByRole("table");
    const telecharger = screen.getByRole("button", { name: /^Télécharger les données/ });
    expect(table.compareDocumentPosition(telecharger) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  test("le bouton de téléchargement dit ce qu'il télécharge", () => {
    render(
      <Cadre title="Répartition horaire" download={{ data: [{ a: 1 }], filename: "horaire" }}>
        graphique
      </Cadre>,
    );
    const bouton = screen.getByRole("button", { name: /^Télécharger les données \(CSV\)\s*: Répartition horaire$/ });
    fireEvent.click(bouton);
    expect(download).toHaveBeenCalledWith("horaire", [{ a: 1 }], "csv");
  });

  test("téléchargement GeoJSON pour les cartes", () => {
    const geojson: FeatureCollection = { type: "FeatureCollection", features: [] };
    render(
      <Cadre title="Aires" download={{ data: geojson, filename: "aires", type: "geojson" }}>
        carte
      </Cadre>,
    );
    fireEvent.click(screen.getByRole("button", { name: /^Télécharger les données \(GeoJSON\)/ }));
    expect(download).toHaveBeenCalledWith("aires", geojson, "geojson");
  });

  test("chargement, erreur, vide : un message, pas de contenu ni d'actions", () => {
    const { rerender } = render(
      <Cadre title="Carte" etat="chargement" tableau={tableau}>
        carte
      </Cadre>,
    );
    expect(screen.getByText("Chargement en cours…")).toBeTruthy();
    expect(screen.queryByText("carte")).toBeNull();
    expect(screen.queryByRole("button")).toBeNull();

    rerender(<Cadre title="Carte" etat="erreur">carte</Cadre>);
    expect(screen.getByText("Un problème est survenu au chargement des données.")).toBeTruthy();

    rerender(<Cadre title="Carte" etat="vide">carte</Cadre>);
    expect(screen.getByText("Pas de données disponibles.")).toBeTruthy();
  });

  test("tableau comme contenu : affiché d'emblée, sans bouton", () => {
    render(<Cadre title="Top 10 des trajets" tableau={tableau} tableauSeul />);
    expect(screen.getByRole("table", { name: "Top 10 des trajets" })).toBeTruthy();
    expect(screen.queryByRole("button")).toBeNull();
  });

  test("phrase de lecture sous le titre quand elle est fournie", () => {
    render(
      <Cadre title="Répartition horaire" lecture="Deux pics : 7 h et 17 h.">
        graphique
      </Cadre>,
    );
    expect(screen.getByText("Deux pics : 7 h et 17 h.")).toBeTruthy();
  });
});
