// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, test, vi } from "vitest";
import { FeatureCollection } from "geojson";
import Frame from "./Frame";

const download = vi.fn<(...args: unknown[]) => void>();
vi.mock("@/helpers/map", () => ({
  downloadData: (...args: unknown[]) => {
    download(...args);
  },
}));

afterEach(cleanup);

const table = {
  headers: ["Heure", "Trajets"],
  rows: [
    ["7 h", 1217],
    ["8 h", 980],
  ],
};

describe("Cadre", () => {
  test("cellule à badge : le badge puis la valeur", () => {
    const badged = { headers: ["Liaison", "Indice"], rows: [["A – B", { value: "0,4", badge: "fort potentiel" }]] };
    render(<Frame title="Liaisons" table={badged} tableOnly />);
    const cell = screen.getByRole("cell");
    expect(cell.textContent).toBe("fort potentiel0,4");
    expect(cell.querySelector(".fr-badge")?.textContent).toBe("fort potentiel");
  });

  test("titre de niveau 3 qui nomme la section", () => {
    render(<Frame title="Répartition horaire">contenu</Frame>);
    expect(screen.getByRole("heading", { level: 3, name: "Répartition horaire" })).toBeTruthy();
    expect(screen.getByRole("region", { name: "Répartition horaire" })).toBeTruthy();
  });

  test("tableau masqué, déplié par le bouton, légendé par le titre", () => {
    render(
      <Frame title="Répartition horaire" table={table}>
        graphique
      </Frame>,
    );
    const button = screen.getByRole("button", { name: "Voir les données en tableau" });
    expect(button.getAttribute("aria-expanded")).toBe("false");
    expect(screen.queryByRole("table")).toBeNull();

    fireEvent.click(button);
    expect(button.getAttribute("aria-expanded")).toBe("true");
    expect(button.textContent).toBe("Masquer le tableau");
    const tableElement = screen.getByRole("table", { name: "Répartition horaire" });
    expect(screen.getAllByRole("columnheader").map((th) => th.textContent)).toEqual(["Heure", "Trajets"]);
    expect(screen.getAllByRole("rowheader").map((th) => th.textContent)).toEqual(["7 h", "8 h"]);
    expect(tableElement.textContent).toContain("1 217");
  });

  test("tableau replié : absent du DOM, calculé seulement au dépliage", () => {
    const compute = vi.fn(() => table);
    const { container } = render(
      <Frame title="Flux" table={compute}>
        carte
      </Frame>,
    );
    expect(container.querySelector("table")).toBeNull();
    expect(compute).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole("button", { name: "Voir les données en tableau" }));
    expect(screen.getByRole("table", { name: "Flux" })).toBeTruthy();
    expect(compute).toHaveBeenCalledTimes(1);
  });

  const rows = (n: number) => ({
    headers: ["Trajet", "Passagers"],
    rows: Array.from({ length: n }, (_, i) => [`T${i + 1}`, i]),
  });
  const rowHeaders = () => screen.getAllByRole("rowheader").map((th) => th.textContent);

  test("tableau paginé par 20 lignes, toutes les lignes consultables", () => {
    render(
      <Frame title="Flux" table={rows(45)}>
        carte
      </Frame>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Voir les données en tableau" }));
    expect(rowHeaders()).toHaveLength(20);
    expect(rowHeaders()[0]).toBe("T1");
    expect(screen.getByText("Page 1 sur 3")).toBeTruthy();
    expect(screen.getByRole<HTMLButtonElement>("button", { name: "Page précédente" }).disabled).toBe(true);

    fireEvent.click(screen.getByRole("button", { name: "Page suivante" }));
    expect(rowHeaders()[0]).toBe("T21");

    fireEvent.click(screen.getByRole("button", { name: "Dernière page" }));
    expect(rowHeaders()).toEqual(["T41", "T42", "T43", "T44", "T45"]);
    expect(screen.getByRole<HTMLButtonElement>("button", { name: "Page suivante" }).disabled).toBe(true);

    fireEvent.click(screen.getByRole("button", { name: "Première page" }));
    expect(rowHeaders()[0]).toBe("T1");
  });

  test("une seule page : pas de pagination", () => {
    render(<Frame title="Flux" table={rows(20)}>carte</Frame>);
    fireEvent.click(screen.getByRole("button", { name: "Voir les données en tableau" }));
    expect(screen.queryByRole("navigation", { name: /Pagination/ })).toBeNull();
  });

  test("boutons sous le tableau : téléchargement sans remonter", () => {
    render(
      <Frame title="Flux" table={rows(45)} download={{ data: [], filename: "flux" }}>
        carte
      </Frame>,
    );
    fireEvent.click(screen.getByRole("button", { name: "Voir les données en tableau" }));
    const tableElement = screen.getByRole("table");
    const downloadButton = screen.getByRole("button", { name: /^Télécharger les données/ });
    expect(tableElement.compareDocumentPosition(downloadButton) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  test("le bouton de téléchargement dit ce qu'il télécharge", () => {
    render(
      <Frame title="Répartition horaire" download={{ data: [{ a: 1 }], filename: "horaire" }}>
        graphique
      </Frame>,
    );
    const button = screen.getByRole("button", { name: /^Télécharger les données \(CSV\)\s*: Répartition horaire$/ });
    fireEvent.click(button);
    expect(download).toHaveBeenCalledWith("horaire", [{ a: 1 }], "csv");
  });

  test("téléchargement GeoJSON pour les cartes", () => {
    const geojson: FeatureCollection = { type: "FeatureCollection", features: [] };
    render(
      <Frame title="Aires" download={{ data: geojson, filename: "aires", type: "geojson" }}>
        carte
      </Frame>,
    );
    fireEvent.click(screen.getByRole("button", { name: /^Télécharger les données \(GeoJSON\)/ }));
    expect(download).toHaveBeenCalledWith("aires", geojson, "geojson");
  });

  test("chargement, erreur, vide : un message, pas de contenu ni d'actions", () => {
    const { rerender } = render(
      <Frame title="Carte" state="loading" table={table}>
        carte
      </Frame>,
    );
    expect(screen.getByText("Chargement en cours…")).toBeTruthy();
    expect(screen.queryByText("carte")).toBeNull();
    expect(screen.queryByRole("button")).toBeNull();

    rerender(<Frame title="Carte" state="error">carte</Frame>);
    expect(screen.getByText("Un problème est survenu au chargement des données.")).toBeTruthy();

    rerender(<Frame title="Carte" state="empty">carte</Frame>);
    expect(screen.getByText("Pas de données disponibles.")).toBeTruthy();
  });

  test("tableau comme contenu : affiché d'emblée, sans bouton", () => {
    render(<Frame title="Top 10 des trajets" table={table} tableOnly />);
    expect(screen.getByRole("table", { name: "Top 10 des trajets" })).toBeTruthy();
    expect(screen.queryByRole("button")).toBeNull();
  });

  test("phrase de lecture sous le titre quand elle est fournie", () => {
    render(
      <Frame title="Répartition horaire" summary="Deux pics : 7 h et 17 h.">
        graphique
      </Frame>,
    );
    expect(screen.getByText("Deux pics : 7 h et 17 h.")).toBeTruthy();
  });
});
