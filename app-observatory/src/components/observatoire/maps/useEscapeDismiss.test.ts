// @vitest-environment jsdom
import { act, fireEvent, renderHook } from "@testing-library/react";
import { describe, expect, test } from "vitest";
import { useEscapeDismiss } from "./useEscapeDismiss";

const pressEscape = () => act(() => void fireEvent.keyDown(document, { key: "Escape" }));

describe("useEscapeDismiss", () => {
  test("Échap ferme l'infobulle de l'élément survolé", () => {
    const { result } = renderHook(() => useEscapeDismiss("Rennes"));
    expect(result.current).toBe(false);
    pressEscape();
    expect(result.current).toBe(true);
  });

  test("autre touche : infobulle conservée", () => {
    const { result } = renderHook(() => useEscapeDismiss("Rennes"));
    act(() => void fireEvent.keyDown(document, { key: "Enter" }));
    expect(result.current).toBe(false);
  });

  test("survol d'un autre élément : l'infobulle réapparaît", () => {
    const { result, rerender } = renderHook(({ key }) => useEscapeDismiss(key), { initialProps: { key: "Rennes" } });
    pressEscape();
    rerender({ key: "Liffré" });
    expect(result.current).toBe(false);
  });
});
