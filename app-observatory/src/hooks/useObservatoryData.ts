import { useDashboardContext } from "@/context/DashboardProvider";
import { GetApiUrl } from "@/helpers/api";
import { useApi } from "@/hooks/useApi";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";

// Récupère un endpoint de l'API observatoire pour le territoire et la période
// courants du dashboard. `code` / `type` / `year` sont ajoutés d'office ; passer
// le reste (`indic=…`, `direction=both`, …) dans `extra`. `GetApiUrl` ajoute en
// plus les paramètres de période (month / trimester / semester).
// `target` remplace le territoire (même période) ; `null` : rien à charger.
export function useObservatoryData<T>(
  route: string,
  extra: string[] = [],
  target?: { code: string; type: PerimeterType } | null,
) {
  const { dashboard } = useDashboardContext();
  const territory = target === undefined ? dashboard.params : target;
  const params = [
    `code=${encodeURIComponent(territory?.code ?? "")}`,
    `type=${encodeURIComponent(territory?.type ?? "")}`,
    `year=${dashboard.params.year}`,
    ...extra,
  ];
  const url = GetApiUrl(route, params);
  const { data, error, loading } = useApi<T>(territory ? url : null);
  return {
    data,
    error,
    loading,
    period: dashboard.params.period,
    type: dashboard.params.type,
  };
}
