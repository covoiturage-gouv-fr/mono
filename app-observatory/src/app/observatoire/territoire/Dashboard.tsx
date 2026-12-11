"use client";
import { useDashboardContext } from "@/context/DashboardProvider";
import { OBSERVATORY_API_URL } from "@/helpers/api";
import { useApi } from "@/hooks/useApi";
import {
  comparisonLabel,
  earliestMonth,
  lastConsolidatedMonth,
  resolveComparison,
  parsePeriod,
  apiPeriod,
  PeriodKind,
  parseTerritoryUrl,
  territoryHref,
  viewsWithPeriods,
  TerritoryUrlState,
} from "@/helpers/territoryUrl";
import { PeriodType } from "@/interfaces/observatoire/componentsInterfaces";
import type { DataTable } from "@/components/observatoire/Frame";
import { fr } from "@codegouvfr/react-dsfr";
import SideMenu from "@codegouvfr/react-dsfr/SideMenu";
import Tile from "@codegouvfr/react-dsfr/Tile";
import { useRouter, useSearchParams } from "next/navigation";
import { useCallback, useEffect, useMemo, useRef } from "react";
import TerritoryHeader from "./TerritoryHeader";
import ViewFilters from "./ViewFilters";
import { nextView, VueId, viewById, views } from "./views";
import { FiguresView, DataView, Flux, IncentivesView, MonthSnapshot, Territories, ViewProps } from "./ViewSections";
import BehaviourView from "./BehaviourView";
import styles from "./Dashboard.module.scss";

const viewContents: Record<VueId, (props: ViewProps) => React.ReactNode> = {
  mois: MonthSnapshot,
  chiffres: FiguresView,
  flux: Flux,
  territoires: Territories,
  comportements: BehaviourView,
  incitations: IncentivesView,
  donnees: DataView,
};

const BASE = "/observatoire/territoire/";

const LAST_RECORD_URL = `${OBSERVATORY_API_URL}/last-record?code=XXXXX&type=country`;

const periodTypes: Record<PeriodKind, PeriodType> = {
  mois: "month",
  trimestre: "trimester",
  semestre: "semester",
  annee: "year",
};

export default function Dashboard({ glossary }: { glossary?: DataTable }) {
  const searchParams = useSearchParams();
  const router = useRouter();
  const { dashboard } = useDashboardContext();
  const state = useMemo(
    () => parseTerritoryUrl(new URLSearchParams(searchParams.toString())),
    [searchParams],
  );
  // Règle de publication de l'API (2 jours après la fin du mois), ramenée au dernier mois
  // chargé si le pipeline a du retard.
  const lastRecord = useApi<{ year: number; month: number } | null>(LAST_RECORD_URL);
  const lastMonth = useMemo(() => {
    const r = lastRecord.data;
    const loaded = r ? `${r.year}-${String(r.month).padStart(2, "0")}` : undefined;
    return earliestMonth(lastConsolidatedMonth(), loaded);
  }, [lastRecord.data]);
  const view = viewById(state.view);
  const nextPeriod = nextView(state.view);
  const yearMonth = view.filters ? (state.yearMonth ?? lastMonth) : lastMonth;
  const href = useCallback(
    (change: Partial<TerritoryUrlState> = {}) => territoryHref(BASE, state, change),
    [state],
  );

  useEffect(() => {
    dashboard.onLoadTerritory({ code: state.code, type: state.type });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [state.code, state.type]);

  const periodKey = viewsWithPeriods.includes(state.view) && state.periodKey ? state.periodKey : yearMonth;
  const comparison = view.comparison
    ? resolveComparison(state.comparison, view.defaultComparison, periodKey)
    : undefined;

  // Les graphes existants lisent leur période et leur maille dans DashboardProvider.
  const api = apiPeriod(periodKey);
  const period = periodTypes[parsePeriod(periodKey)!.kind];
  const observe = state.view === "flux" ? state.filters.maille : "com";
  useEffect(() => {
    // onLoadTerritory remet observe à "com" : on réapplique à la fin du chargement.
    if (!dashboard.loading) dashboard.getParams({ ...api, period, observe });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [periodKey, observe, dashboard.loading]);
  const { params } = dashboard;
  // Seul le territoire conditionne l'affichage. Changer de période ou de maille ne démonte pas la vue
  // (sinon toutes les cartes se rechargent) : chaque composant garde son URL jusqu'à la
  // resynchronisation des paramètres, puis ne recharge que ce qui en dépend.
  const ready =
    !lastRecord.loading && !dashboard.loading && params.code === state.code && params.type === state.type;
  const ViewContent = viewContents[state.view];

  const name = dashboard.params.name;
  // Next réécrit le titre du layout, de façon asynchrone, après chaque navigation client.
  useEffect(() => {
    const title = `${view.label} — ${name} | Observatoire.covoiturage.gouv.fr`;
    const apply = () => {
      if (document.title !== title) document.title = title;
    };
    apply();
    const observer = new MutationObserver(apply);
    observer.observe(document.head, { subtree: true, childList: true, characterData: true });
    return () => observer.disconnect();
  }, [view.label, name]);

  // Navigation client : sans ça le focus reste sur le lien cliqué, le lecteur d’écran ne lit pas la nouvelle vue.
  const titleRef = useRef<HTMLHeadingElement>(null);
  const previousView = useRef(state.view);
  useEffect(() => {
    if (previousView.current === state.view) return;
    previousView.current = state.view;
    titleRef.current?.focus({ preventScroll: true });
    titleRef.current?.scrollIntoView({ block: "nearest" });
  }, [state.view]);

  const status = view.filters
    ? `${view.label} : ${comparisonLabel(periodKey, comparison)}`
    : view.label;

  return (
    <>
      <TerritoryHeader
        name={name}
        loading={dashboard.loading}
        state={state}
        lastMonth={lastMonth}
        href={href}
      />
      <div className={fr.cx("fr-grid-row", "fr-grid-row--gutters", "fr-pt-3w", "fr-pb-6w")}>
        <div className={fr.cx("fr-col-12", "fr-col-md-3")}>
          <SideMenu
            className={styles.sideMenu}
            align="left"
            sticky
            aria-label="Vues du territoire"
            burgerMenuButtonText={view.label}
            items={views.map((v) => ({
              text: v.label,
              isActive: v.id === state.view,
              linkProps: { href: href({ view: v.id }), scroll: false },
            }))}
          />
        </div>
        <div className={fr.cx("fr-col-12", "fr-col-md-9")}>
          <p role="status" className={fr.cx("fr-sr-only")}>
            {status}
          </p>
          <section aria-labelledby="view-title">
            <h2 id="view-title" ref={titleRef} tabIndex={-1} className={fr.cx("fr-h3", "fr-mb-1w")}>
              {view.label}
            </h2>
            {state.view !== "donnees" && (
              <p className={fr.cx("fr-text--lead", "fr-text--md")}>
                <i>{comparisonLabel(periodKey, comparison)}</i>
              </p>
            )}
            {view.filters && (
              <ViewFilters
                state={state}
                periodKey={periodKey}
                comparison={comparison}
                compareWith={view.comparison}
                lastMonth={lastMonth}
                onChange={(change) => router.replace(href(change), { scroll: false })}
              />
            )}
            {ready ? (
              <ViewContent
                code={state.code}
                type={state.type}
                yearMonth={yearMonth}
                periodKey={periodKey}
                comparison={comparison}
                filters={state.filters}
                glossary={glossary}
                territoryLink={(code, type) => href({ code, type })}
                onFiltersChange={(filters) => router.replace(href({ filters }), { scroll: false })}
              />
            ) : (
              <p className={fr.cx("fr-text--sm")}>Chargement…</p>
            )}
          </section>
          {state.view !== "mois" && state.view !== "donnees" && (
            <div className={fr.cx("fr-mt-6w")}>
              <p className={fr.cx("fr-text--sm", "fr-mb-1w")}>Vue suivante</p>
              <div className={fr.cx("fr-grid-row")}>
                <div className={fr.cx("fr-col-12", "fr-col-sm-6")}>
                  <Tile
                    small
                    orientation="horizontal"
                    titleAs="h3"
                    title={nextPeriod.label}
                    desc={nextPeriod.description}
                    linkProps={{ href: href({ view: nextPeriod.id }), scroll: false }}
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
