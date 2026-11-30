// @vitest-environment jsdom
import { act, cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, test, vi } from "vitest";
import ChargementDiffere from "./ChargementDiffere";

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const stubObserver = () => {
  const instances: { callback: IntersectionObserverCallback; disconnect: () => void }[] = [];
  vi.stubGlobal(
    "IntersectionObserver",
    class {
      callback: IntersectionObserverCallback;
      disconnect = vi.fn();
      constructor(callback: IntersectionObserverCallback) {
        this.callback = callback;
        instances.push(this);
      }
      observe = vi.fn();
    },
  );
  return instances;
};

describe("ChargementDiffere", () => {
  test("titre et message tant que le bloc n'approche pas de l'écran, puis le contenu", () => {
    const observers = stubObserver();
    render(
      <ChargementDiffere title="Aires de covoiturage">
        <p>carte</p>
      </ChargementDiffere>,
    );
    expect(screen.getByRole("heading", { name: "Aires de covoiturage" })).toBeTruthy();
    expect(screen.queryByText("carte")).toBeNull();

    act(() => observers[0].callback([{ isIntersecting: true } as IntersectionObserverEntry], {} as IntersectionObserver));
    expect(screen.getByText("carte")).toBeTruthy();
    expect(observers[0].disconnect).toHaveBeenCalled();
  });

  test("la hauteur reste réservée une fois le contenu affiché : pas d'effet cascade sur les blocs suivants", () => {
    const observers = stubObserver();
    const { container } = render(
      <ChargementDiffere title="Flux" hauteur="60vh">
        <p>carte en chargement</p>
      </ChargementDiffere>,
    );
    act(() => observers[0].callback([{ isIntersecting: true } as IntersectionObserverEntry], {} as IntersectionObserver));
    expect(screen.getByText("carte en chargement")).toBeTruthy();
    expect((container.firstElementChild as HTMLElement).style.minHeight).toBe("60vh");
  });

  test("sans IntersectionObserver : contenu affiché tout de suite", () => {
    vi.stubGlobal("IntersectionObserver", undefined);
    render(
      <ChargementDiffere title="Aires de covoiturage">
        <p>carte</p>
      </ChargementDiffere>,
    );
    expect(screen.getByText("carte")).toBeTruthy();
  });
});
