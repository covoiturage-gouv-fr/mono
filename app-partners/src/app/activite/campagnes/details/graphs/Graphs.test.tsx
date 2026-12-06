// @vitest-environment jsdom
import { ApiError, UNREACHABLE_MESSAGE } from "@/hooks/useApi";
import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, test, vi } from "vitest";
import JourneysGraph from "./JourneysGraph";
import OperatorsGraph from "./OperatorsGraph";

const state = vi.hoisted(() => ({ value: {} }));
vi.mock("@/hooks/api", () => ({
  useIncentiveGraph: () => state.value,
  useOperatorsGraph: () => state.value,
}));
vi.mock("react-chartjs-2", () => ({ Line: () => <canvas data-testid="chart" /> }));

afterEach(cleanup);

const graphs = [
  ["JourneysGraph", JourneysGraph],
  ["OperatorsGraph", OperatorsGraph],
] as const;

describe.each(graphs)("%s", (_name, Graph) => {
  const renderGraph = (value: Record<string, unknown>) => {
    state.value = { data: undefined, error: null, loading: false, ...value };
    render(<Graph title="Trajets" campaignId={1} />);
  };

  test("503 : placeholder indisponible, en-tête conservé", () => {
    renderGraph({ error: new ApiError("Le service a rencontré une erreur interne (503).", 503) });
    expect(screen.getByRole("alert").textContent).toBe(
      "Statistiques momentanément indisponibles. Réessayez dans quelques instants.",
    );
    expect(screen.getByText("Trajets")).toBeTruthy();
    expect(screen.getByText("Evolution mensuelle")).toBeTruthy();
    expect(screen.queryByTestId("chart")).toBeNull();
  });

  test("403 : état informatif, pas une panne", () => {
    renderGraph({ error: new ApiError("x", 403) });
    const status = screen.getByRole("status");
    expect(status.textContent).toContain("Statistiques non accessibles");
    expect(status.textContent).toContain("Votre compte n'est rattaché à aucun territoire ni opérateur");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  test("404 : campagne hors périmètre", () => {
    renderGraph({ error: new ApiError("x", 404) });
    expect(screen.getByRole("status").textContent).toContain("Cette campagne ne fait pas partie de votre périmètre.");
  });

  test("500 : même message que le 503, sans code HTTP", () => {
    renderGraph({ error: new ApiError("Une erreur technique est survenue. Réessayez plus tard.", 500) });
    expect(screen.getByRole("alert").textContent).toBe(
      "Statistiques momentanément indisponibles. Réessayez dans quelques instants.",
    );
  });

  test("service injoignable : même message que le 503", () => {
    renderGraph({ error: new Error(UNREACHABLE_MESSAGE) });
    expect(screen.getByRole("alert").textContent).toContain("momentanément indisponibles");
  });

  test("autre erreur : titre générique et message utilisateur", () => {
    renderGraph({ error: new ApiError("Élément introuvable.", 400) });
    const alert = screen.getByRole("alert");
    expect(alert.textContent).toContain("Erreur de chargement du graphique");
    expect(alert.textContent).toContain("Élément introuvable.");
  });

  test("chargement", () => {
    renderGraph({ loading: true });
    expect(screen.getByRole("status").textContent).toBe("Chargement…");
  });

  test("aucune donnée", () => {
    renderGraph({ data: [] });
    const status = screen.getByRole("status");
    expect(status.textContent).toContain("Aucune donnée disponible");
    expect(status.textContent).toContain("derniers mois");
  });

  test("données : graphique rendu, pas de placeholder", () => {
    renderGraph({ data: [{ month: 1, year: 2026, journeys: 3, incented_journeys: 2, operator_name: "Karos" }] });
    expect(screen.getByTestId("chart")).toBeTruthy();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByRole("status")).toBeNull();
  });

  test("mois en cours en dernier : mention provisoire", () => {
    const now = new Date();
    const row = { month: now.getMonth() + 1, year: now.getFullYear(), journeys: 3, incented_journeys: 2 };
    renderGraph({ data: [{ ...row, operator_name: "Karos" }] });
    expect(screen.getByText("Mois en cours : données provisoires")).toBeTruthy();
  });

  test("campagne terminée : pas de mention", () => {
    renderGraph({ data: [{ month: 1, year: 2026, journeys: 3, incented_journeys: 2, operator_name: "Karos" }] });
    expect(screen.queryByText("Mois en cours : données provisoires")).toBeNull();
  });
});
