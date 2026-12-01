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

  test("cercles proportionnels : une case par cercle, libellé sous le cercle", () => {
    render(<Legendes legend={[{ title: "Véhicules", type: "proportional_circles", classes }]} />);
    const legende = screen.getByRole("group", { name: "Véhicules" });
    expect(within(legende).getAllByRole("listitem")).toHaveLength(3);
    expect(within(legende).getByText("6 – 12")).toBeTruthy();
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
