"use client";
import { useDashboardContext } from "@/context/DashboardProvider";
import {
  comparaisonLabel,
  comparaisonOptions,
  lastConsolidatedMonth,
  parsePeriode,
  periodeApi,
  PeriodeKind,
  parseTerritoireUrl,
  territoireHref,
  vuesAvecPeriodes,
  TerritoireUrlState,
} from "@/helpers/territoireUrl";
import { PeriodType } from "@/interfaces/observatoire/componentsInterfaces";
import type { Tableau } from "@/components/observatoire/Cadre";
import { fr } from "@codegouvfr/react-dsfr";
import SideMenu from "@codegouvfr/react-dsfr/SideMenu";
import Tile from "@codegouvfr/react-dsfr/Tile";
import { useRouter, useSearchParams } from "next/navigation";
import { useCallback, useEffect, useMemo, useRef } from "react";
import TerritoireHeader from "./TerritoireHeader";
import ViewFilters from "./ViewFilters";
import { nextVue, VueId, vueById, vues } from "./views";
import { Chiffres, Donnees, Flux, Incitations, PhotoDuMois, VueProps } from "./Vues";

const contenus: Record<VueId, (props: VueProps) => React.ReactNode> = {
  mois: PhotoDuMois,
  chiffres: Chiffres,
  flux: Flux,
  incitations: Incitations,
  donnees: Donnees,
};

const BASE = "/observatoire/territoire/";

const periodTypes: Record<PeriodeKind, PeriodType> = {
  mois: "month",
  trimestre: "trimester",
  semestre: "semester",
  annee: "year",
};

export default function Dashboard({ glossaire }: { glossaire?: Tableau }) {
  const searchParams = useSearchParams();
  const router = useRouter();
  const { dashboard } = useDashboardContext();
  const state = useMemo(
    () => parseTerritoireUrl(new URLSearchParams(searchParams.toString())),
    [searchParams],
  );
  const dernierMois = useMemo(() => lastConsolidatedMonth(), []);
  const vue = vueById(state.vue);
  const suivante = nextVue(state.vue);
  const mois = vue.filtres ? (state.mois ?? dernierMois) : dernierMois;
  const href = useCallback(
    (change: Partial<TerritoireUrlState> = {}) => territoireHref(BASE, state, change),
    [state],
  );

  useEffect(() => {
    dashboard.onLoadTerritory({ code: state.code, type: state.type });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [state.code, state.type]);

  const periode = vuesAvecPeriodes.includes(state.vue) && state.periode ? state.periode : mois;
  // La Photo du mois compare toujours au mois précédent ; sinon, repli sur la première comparaison disponible.
  const voulue = vue.filtres ? state.comparaison : "precedente";
  const disponibles = comparaisonOptions(periode).map((o) => o.value);
  const comparaison = !vue.comparaison ? undefined : disponibles.includes(voulue) ? voulue : disponibles[0];

  // Les graphes existants lisent leur période et leur maille dans DashboardProvider.
  const api = periodeApi(periode);
  const period = periodTypes[parsePeriode(periode)!.kind];
  const observe = state.vue === "flux" ? state.filtres.maille : "com";
  useEffect(() => {
    // onLoadTerritory remet observe à "com" : on réapplique à la fin du chargement.
    if (!dashboard.loading) dashboard.getParams({ ...api, period, observe });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [periode, observe, dashboard.loading]);
  const { params } = dashboard;
  // Seul le territoire conditionne l'affichage. Changer de période ou de maille ne démonte pas la vue
  // (sinon toutes les cartes se rechargent) : chaque composant garde son URL jusqu'à la
  // resynchronisation des paramètres, puis ne recharge que ce qui en dépend.
  const pret = !dashboard.loading && params.code === state.code && params.type === state.type;
  const Contenu = contenus[state.vue];

  const name = dashboard.params.name;
  // Next réécrit le titre du layout, de façon asynchrone, après chaque navigation client.
  useEffect(() => {
    const title = `${vue.label} — ${name} | Observatoire.covoiturage.gouv.fr`;
    const apply = () => {
      if (document.title !== title) document.title = title;
    };
    apply();
    const observer = new MutationObserver(apply);
    observer.observe(document.head, { subtree: true, childList: true, characterData: true });
    return () => observer.disconnect();
  }, [vue.label, name]);

  // Navigation client : sans ça le focus reste sur le lien cliqué, le lecteur d’écran ne lit pas la nouvelle vue.
  const titleRef = useRef<HTMLHeadingElement>(null);
  const previousVue = useRef(state.vue);
  useEffect(() => {
    if (previousVue.current === state.vue) return;
    previousVue.current = state.vue;
    titleRef.current?.focus({ preventScroll: true });
    titleRef.current?.scrollIntoView({ block: "nearest" });
  }, [state.vue]);

  const status = vue.filtres
    ? `${vue.label} : ${comparaisonLabel(periode, comparaison)}`
    : vue.label;

  return (
    <>
      <TerritoireHeader
        name={name}
        loading={dashboard.loading}
        state={state}
        dernierMois={dernierMois}
        href={href}
      />
      <div className={fr.cx("fr-grid-row", "fr-grid-row--gutters", "fr-pt-3w", "fr-pb-6w")}>
        <div className={fr.cx("fr-col-12", "fr-col-md-3")}>
          <SideMenu
            align="left"
            sticky
            aria-label="Vues du territoire"
            burgerMenuButtonText={vue.label}
            items={vues.map((v) => ({
              text: v.label,
              isActive: v.id === state.vue,
              linkProps: { href: href({ vue: v.id }), scroll: false },
            }))}
          />
        </div>
        <div className={fr.cx("fr-col-12", "fr-col-md-9")}>
          <p role="status" className={fr.cx("fr-sr-only")}>
            {status}
          </p>
          <section aria-labelledby="vue-titre">
            <h2 id="vue-titre" ref={titleRef} tabIndex={-1} className={fr.cx("fr-h3", "fr-mb-1w")}>
              {vue.label}
            </h2>
            {state.vue !== "donnees" && (
              <p className={fr.cx("fr-text--lead", "fr-text--md")}>
                <i>{comparaisonLabel(periode, comparaison)}</i>
              </p>
            )}
            {vue.filtres && (
              <ViewFilters
                state={state}
                periode={periode}
                comparaison={comparaison}
                comparer={vue.comparaison}
                dernierMois={dernierMois}
                onChange={(change) => router.replace(href(change), { scroll: false })}
              />
            )}
            {pret ? (
              <Contenu
                code={state.code}
                type={state.type}
                mois={mois}
                periode={periode}
                comparaison={comparaison}
                filtres={state.filtres}
                glossaire={glossaire}
              />
            ) : (
              <p className={fr.cx("fr-text--sm")}>Chargement…</p>
            )}
          </section>
          {state.vue !== "mois" && state.vue !== "donnees" && (
            <div className={fr.cx("fr-mt-6w")}>
              <p className={fr.cx("fr-text--sm", "fr-mb-1w")}>Vue suivante</p>
              <div className={fr.cx("fr-grid-row")}>
                <div className={fr.cx("fr-col-12", "fr-col-sm-6")}>
                  <Tile
                    small
                    orientation="horizontal"
                    titleAs="h3"
                    title={suivante.label}
                    desc={suivante.description}
                    linkProps={{ href: href({ vue: suivante.id }), scroll: false }}
                    enlargeLinkOrButton
                  />
                </div>
              </div>
            </div>
          )}
        </div>
      </div>
    </>
  );
}
