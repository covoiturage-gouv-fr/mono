// @vitest-environment jsdom
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, test, vi } from "vitest";
import LoadError from "./LoadError";

afterEach(cleanup);

describe("LoadError", () => {
  test("affiche le libellé suivi de la cause et relance sur Réessayer", () => {
    const onRetry = vi.fn();
    render(<LoadError error={new Error("Service injoignable.")} label="Chargement impossible." onRetry={onRetry} />);

    expect(screen.getByRole("alert").textContent).toContain("Chargement impossible. Service injoignable.");
    fireEvent.click(screen.getByRole("button", { name: "Réessayer" }));
    expect(onRetry).toHaveBeenCalledOnce();
  });

  test("sans onRetry, pas de bouton", () => {
    render(<LoadError error={new Error("Oups")} />);

    expect(screen.queryByRole("button")).toBeNull();
  });
});
