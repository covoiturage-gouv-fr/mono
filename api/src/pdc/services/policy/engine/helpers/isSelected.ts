import type { TerritoryCodeInterface, TerritorySelectorsInterface } from "../../interfaces/index.ts";

export function isSelected(
  code: TerritoryCodeInterface,
  selectors: TerritorySelectorsInterface,
): boolean {
  if (!code) return false;
  for (const key of Object.keys(selectors)) {
    const value = code[key as keyof TerritoryCodeInterface];
    if (selectors[key as keyof TerritorySelectorsInterface]!.indexOf(value as string) >= 0) {
      return true;
    }
  }
  return false;
}
