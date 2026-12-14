import { CompareEntry, compareUrl } from "@/helpers/compare";
import { useApi } from "@/hooks/useApi";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";

/** Le territoire puis ses références ; vide tant que /compare n'a pas répondu ou en cas d'erreur. */
export const useCompareEntries = (code: string, type: PerimeterType, periodKey: string): CompareEntry[] =>
  useApi<CompareEntry[]>(compareUrl(code, type, periodKey)).data ?? [];
