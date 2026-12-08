// @vitest-environment jsdom
import { ApiError, UNREACHABLE_MESSAGE } from "@/hooks/useApi";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import CampaignDetails from "./CampaignDetailsPage";

const state = vi.hoisted(() => ({ value: {}, id: "12", refetch: vi.fn() }));
vi.mock("@/hooks/api", () => ({ useCampaignFind: () => ({ ...state.value, refetch: state.refetch }) }));
vi.mock("@/providers/AuthProvider", () => ({ useAuth: () => ({ user: undefined, simulatedRole: undefined }) }));
vi.mock("next/navigation", () => ({
  notFound: () => {
    throw new Error("NEXT_NOT_FOUND");
  },
  useRouter: () => ({ push: vi.fn() }),
  useSearchParams: () => ({ get: () => state.id }),
}));
vi.mock("@/components/layout/Loading", () => ({ default: () => <p>loading</p> }));
vi.mock("@/components/campaign/DescriptiveSheetUrlEditor", () => ({ default: () => null }));
vi.mock("./APDFTable", () => ({ default: () => null }));
vi.mock("./graphs/JourneysGraph", () => ({ default: () => null }));
vi.mock("./graphs/OperatorsGraph", () => ({ default: () => null }));

beforeEach(() => {
  state.id = "12";
  state.refetch.mockClear();
});
afterEach(cleanup);

const renderPage = (value: Record<string, unknown>) => {
  state.value = { data: undefined, error: null, loading: false, ...value };
  render(<CampaignDetails />);
};

describe("CampaignDetails erreurs", () => {
  test("404 : page non trouvée", () => {
    expect(() => renderPage({ error: new ApiError("Élément introuvable.", 404) })).toThrow("NEXT_NOT_FOUND");
  });

  test("id absent : page non trouvée", () => {
    state.id = "";
    expect(() => renderPage({})).toThrow("NEXT_NOT_FOUND");
  });

  test("403 : message d'accès", () => {
    renderPage({ error: new ApiError("x", 403) });
    expect(screen.getByRole("alert").textContent).toContain("Vous n'avez pas accès à cette campagne.");
  });

  test.each([
    ["503", new ApiError("x", 503)],
    ["500", new ApiError("x", 500)],
    ["réseau", new Error(UNREACHABLE_MESSAGE)],
  ])("%s : service indisponible et bouton Réessayer", (_n, error) => {
    renderPage({ error });
    expect(screen.getByRole("alert").textContent).toContain(
      "Le service est momentanément indisponible. Réessayez dans quelques instants.",
    );
    fireEvent.click(screen.getByRole("button", { name: "Réessayer" }));
    expect(state.refetch).toHaveBeenCalledTimes(1);
  });
});
