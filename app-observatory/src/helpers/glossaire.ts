import type { Tableau } from "@/components/observatoire/Cadre";

const UNITE = /^Unité\s*:\s*/i;
const DEFINITION = /^Définition\s*:\s*/i;

/**
 * Tableau du glossaire à partir du Markdown de la page CMS « glossaire-des-indicateurs » :
 * une section `## Indicateur` par ligne. L'unité (puce « Unité : ») n'est pas reprise ;
 * les autres puces (préfixe « Définition : » oublié, précisions) forment la définition.
 */
export const tableauGlossaire = (markdown: string): Tableau | undefined => {
  const rows = markdown
    .split(/^## /m)
    .slice(1)
    .map((section) => {
      const [titre, ...lignes] = section.split("\n");
      const puces = lignes.map((l) => l.trim()).filter((l) => l.startsWith("-")).map((l) => l.slice(1).trim());
      const definition = puces
        .filter((p) => !UNITE.test(p))
        .map((p) => p.replace(DEFINITION, ""))
        .join(" ");
      return [titre.trim(), definition];
    });
  return rows.length ? { headers: ["Indicateur", "Définition"], rows } : undefined;
};
