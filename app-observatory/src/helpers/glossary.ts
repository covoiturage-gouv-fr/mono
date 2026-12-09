import type { DataTable } from "@/components/observatoire/Frame";

const UNIT_PREFIX = /^Unité\s*:\s*/i;
const DEFINITION_PREFIX = /^Définition\s*:\s*/i;

/**
 * Tableau du glossaire à partir du Markdown de la page CMS « glossaire-des-indicateurs » :
 * une section `## Indicateur` par ligne. L'unité (puce « Unité : ») n'est pas reprise ;
 * les autres puces (préfixe « Définition : » oublié, précisions) forment la définition.
 */
export const glossaryTable = (markdown: string): DataTable | undefined => {
  const rows = markdown
    .split(/^## /m)
    .slice(1)
    .map((section) => {
      const [title, ...rows] = section.split("\n");
      const bullets = rows.map((l) => l.trim()).filter((l) => l.startsWith("-")).map((l) => l.slice(1).trim());
      const definition = bullets
        .filter((p) => !UNIT_PREFIX.test(p))
        .map((p) => p.replace(DEFINITION_PREFIX, ""))
        .join(" ");
      return [title.trim(), definition];
    });
  return rows.length ? { headers: ["Indicateur", "Définition"], rows } : undefined;
};
