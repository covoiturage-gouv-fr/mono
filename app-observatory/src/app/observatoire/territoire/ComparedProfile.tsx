"use client";
import Frame from "@/components/observatoire/Frame";
import { CompareEntry, compareUrl, profileTable } from "@/helpers/compare";
import { useApi } from "@/hooks/useApi";
import { PerimeterType } from "@/interfaces/observatoire/Perimeter";

/** Le territoire face à la maille supérieure et à la France, indicateur par indicateur. */
export default function ComparedProfile(props: { code: string; type: PerimeterType; yearMonth: string }) {
  const { data, error, loading } = useApi<CompareEntry[]>(compareUrl(props.code, props.type, props.yearMonth));
  const table = profileTable(data ?? []);
  return (
    <Frame
      title="Profil comparé"
      summary="Écart avec la maille supérieure ; avec la France pour la distance et la durée."
      state={loading ? "loading" : error ? "error" : table?.rows.length ? undefined : "empty"}
      table={table}
      tableOnly
    />
  );
}
