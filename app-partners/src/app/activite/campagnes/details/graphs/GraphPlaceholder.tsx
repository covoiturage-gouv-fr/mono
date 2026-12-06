import { ApiError, isServiceUnavailable } from "@/hooks/useApi";
import { fr } from "@codegouvfr/react-dsfr";
import type { ReactNode } from "react";

export const UNAVAILABLE_TEXT = "Statistiques momentanément indisponibles. Réessayez dans quelques instants.";

type Kind = "loading" | "unavailable" | "error" | "empty" | "forbidden";

// Occupe la place du graphique (ratio 2:1 de chart.js) pour éviter tout saut de mise en page.
export function GraphPlaceholder({ kind, title, children }: { kind: Kind; title?: string; children: ReactNode }) {
  return (
    <div
      role={kind === "unavailable" || kind === "error" ? "alert" : "status"}
      className={fr.cx("fr-px-4w", "fr-py-2w")}
      style={{
        aspectRatio: "2 / 1",
        display: "flex",
        flexDirection: "column",
        alignItems: "center",
        justifyContent: "center",
        textAlign: "center",
        backgroundColor: "var(--background-alt-grey)",
        border: "1px solid var(--border-default-grey)",
      }}
    >
      {title && <p className={fr.cx("fr-text--bold", "fr-mb-1v")}>{title}</p>}
      <p className={fr.cx("fr-mb-0")}>{children}</p>
    </div>
  );
}

// Renvoie le placeholder adapté à l'état de la requête, ou null quand le graphique peut s'afficher.
export function graphPlaceholder(
  { loading, error, empty }: { loading: boolean; error: Error | null; empty: boolean },
  emptyMessage: string,
) {
  if (error) {
    const status = error instanceof ApiError ? error.status : undefined;
    if (status === 403 || status === 404) {
      return (
        <GraphPlaceholder kind="forbidden" title="Statistiques non accessibles">
          {status === 403
            ? "Votre compte n'est rattaché à aucun territoire ni opérateur : les statistiques de cette campagne ne peuvent pas être affichées. Contactez votre administrateur ou le support."
            : "Cette campagne ne fait pas partie de votre périmètre."}
        </GraphPlaceholder>
      );
    }
    return isServiceUnavailable(error) || (status !== undefined && status >= 500) ? (
      <GraphPlaceholder kind="unavailable">{UNAVAILABLE_TEXT}</GraphPlaceholder>
    ) : (
      <GraphPlaceholder kind="error" title="Erreur de chargement du graphique">
        {error.message}
      </GraphPlaceholder>
    );
  }
  if (loading) return <GraphPlaceholder kind="loading">Chargement…</GraphPlaceholder>;
  if (empty) {
    return (
      <GraphPlaceholder kind="empty" title="Aucune donnée disponible">
        {emptyMessage}
      </GraphPlaceholder>
    );
  }
  return null;
}
