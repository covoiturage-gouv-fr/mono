import { fetchAPI } from "@/helpers/cms";
import { tableauGlossaire } from "@/helpers/glossaire";
import { Page as PageCms } from "@/interfaces/cms/strapi";
import { Suspense } from "react";
import Dashboard from "./Dashboard";

// Lu au build dans la page CMS du glossaire ; CMS injoignable : la vue Données renvoie vers la page.
async function chargerGlossaire() {
  try {
    const { data } = await fetchAPI<PageCms>("/pages", {
      filters: { slug: { $eq: "glossaire-des-indicateurs" } },
      fields: ["content"],
    });
    const content = data?.[0]?.attributes.content;
    return content ? tableauGlossaire(content) : undefined;
  } catch {
    return undefined;
  }
}

export default async function Page() {
  const glossaire = await chargerGlossaire();
  return (
    <div id="content">
      <Suspense>
        <Dashboard glossaire={glossaire} />
      </Suspense>
    </div>
  );
}
