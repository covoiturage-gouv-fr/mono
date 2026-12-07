import { fetchAPI } from "@/helpers/cms";
import { glossaryTable } from "@/helpers/glossary";
import { Page as PageCms } from "@/interfaces/cms/strapi";
import { Suspense } from "react";
import Dashboard from "./Dashboard";

// Lu au build dans la page CMS du glossaire ; CMS injoignable : la vue Données renvoie vers la page.
async function loadGlossary() {
  try {
    const { data } = await fetchAPI<PageCms>("/pages", {
      filters: { slug: { $eq: "glossaire-des-indicateurs" } },
      fields: ["content"],
    });
    const content = data?.[0]?.attributes.content;
    return content ? glossaryTable(content) : undefined;
  } catch {
    return undefined;
  }
}

export default async function Page() {
  const glossary = await loadGlossary();
  return (
    <div id="content">
      <Suspense>
        <Dashboard glossary={glossary} />
      </Suspense>
    </div>
  );
}
