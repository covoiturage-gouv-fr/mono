// @vitest-environment jsdom
import { cleanup, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, test } from "vitest";
import { Legendes } from "./Legend";

afterEach(cleanup);

const classes = [
  { color: [0, 0, 145], val: "1 – 3", width: 2 },
  { color: [0, 0, 145], val: "3 – 6", width: 6 },
  { color: [0, 0, 145], val: "6 – 12", width: 12 },
];

describe("Legendes", () => {
  test("une case par classe, de gauche à droite dans l'ordre des classes", () => {
    render(<Legendes legend={[{ title: "Passagers", type: "interval", classes }]} />);
    const legende = screen.getByRole("group", { name: "Passagers" });
    expect(within(legende).getAllByRole("listitem").map((li) => li.textContent)).toEqual([
      "1 – 3",
      "3 – 6",
      "6 – 12",
    ]);
  });

  test("cercles proportionnels : imbriqués, du plus grand au plus petit, un libellé par cercle", () => {
    const { container } = render(<Legendes legend={[{ title: "Véhicules", type: "proportional_circles", classes }]} />);
    expect(screen.getByRole("group", { name: "Véhicules" })).toBeTruthy();
    expect(Array.from(container.querySelectorAll("circle")).map((c) => c.getAttribute("r"))).toEqual(["12", "6", "2"]);
    expect(Array.from(container.querySelectorAll("text")).map((t) => t.textContent)).toEqual(["6 – 12", "3 – 6", "1 – 3"]);
  });

  test("cercles proportionnels : valeurs lues par les lecteurs d'écran (le dessin est masqué)", () => {
    render(<Legendes legend={[{ title: "Véhicules", type: "proportional_circles", classes }]} />);
    const legende = screen.getByRole("group", { name: "Véhicules" });
    expect(within(legende).getAllByRole("listitem").map((li) => li.textContent)).toEqual(["6 – 12", "3 – 6", "1 – 3"]);
  });

  test("cercles proportionnels : trait horizontal depuis le sommet de chaque cercle", () => {
    const { container } = render(<Legendes legend={[{ title: "Véhicules", type: "proportional_circles", classes }]} />);
    const sommets = Array.from(container.querySelectorAll("circle")).map(
      (c) => Number(c.getAttribute("cy")) - Number(c.getAttribute("r")),
    );
    const traits = Array.from(container.querySelectorAll("line")).map((l) => [
      Number(l.getAttribute("y1")),
      Number(l.getAttribute("y2")),
    ]);
    expect(traits).toEqual(sommets.map((y) => [y, y]));
  });

  test("cercles proportionnels : libellés jamais superposés", () => {
    const proches = [40, 20, 10, 5].map((width, i) => ({ color: [229, 229, 224], val: `v${i}`, width }));
    const { container } = render(<Legendes legend={[{ title: "Véhicules", type: "proportional_circles", classes: proches }]} />);
    const ys = Array.from(container.querySelectorAll("text")).map((t) => Number(t.getAttribute("y")));
    ys.slice(1).forEach((y, i) => expect(y - ys[i]).toBeGreaterThanOrEqual(13));
  });

  test("plusieurs légendes côte à côte, rangées par `order`", () => {
    render(
      <Legendes
        legend={[
          { title: "Véhicules", type: "proportional_circles", classes, order: 2 },
          { title: "Taux d’occupation", type: "interval", classes, order: 1 },
        ]}
      />,
    );
    expect(screen.getAllByRole("group").map((g) => g.getAttribute("aria-label"))).toEqual([
      "Taux d’occupation",
      "Véhicules",
    ]);
  });

  test("sous-titre et note conservés", () => {
    render(<Legendes legend={[{ title: "Aires", type: "categories", classes, subtitle: "Par type", note: "Source : BNLC" }]} />);
    expect(screen.getByText("Par type")).toBeTruthy();
    expect(screen.getByText("Source : BNLC")).toBeTruthy();
  });

  test("sans légende : rien", () => {
    const { container } = render(<Legendes legend={[]} />);
    expect(container.innerHTML).toBe("");
  });
});
