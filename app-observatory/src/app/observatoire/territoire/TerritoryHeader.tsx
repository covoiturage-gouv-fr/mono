"use client";
import SelectTerritory from "@/components/observatoire/SelectTerritory";
import { territoryInfoUrl, territoryLevels, TerritoryInfo } from "@/helpers/territory";
import { codeLabel, monthEnd, TerritoryUrlState } from "@/helpers/territoryUrl";
import { fr } from "@codegouvfr/react-dsfr";
import Breadcrumb from "@codegouvfr/react-dsfr/Breadcrumb";
import { useApi } from "@/hooks/useApi";
import TerritoryLevels from "./TerritoryLevels";

export default function TerritoryHeader(props: {
  name: string;
  loading: boolean;
  state: TerritoryUrlState;
  lastMonth: string;
  href: (change?: Partial<TerritoryUrlState>) => string;
}) {
  const { state, href } = props;
  const info = useApi<TerritoryInfo | null>(territoryInfoUrl(state.code, state.type));
  const levels = territoryLevels(state.type, state.code, props.loading ? "…" : props.name, info.data ?? undefined);
  // Fragment : la barre d'appartenance a la page pour conteneur, sinon elle ne colle pas au défilement.
  return (
    <>
      <div className={fr.cx("fr-pt-2w")}>
        <Breadcrumb
          className={fr.cx("fr-mb-3w")}
          homeLinkProps={{ href: "/" }}
          segments={[{ label: "Observatoire", linkProps: { href: "/observatoire/territoire/" } }]}
          currentPageLabel={props.loading ? "…" : props.name}
        />
        <div className={fr.cx("fr-grid-row", "fr-grid-row--gutters", "fr-grid-row--middle", "fr-mb-2w")}>
          <div className={fr.cx("fr-col-12", "fr-col-md-7")}>
            <h1 className={fr.cx("fr-mb-1w")}>{props.loading ? "…" : props.name}</h1>
            <p className={fr.cx("fr-text--sm", "fr-mb-0")}>
              {levels[0].label} ·{" "}
              {codeLabel(state.type, state.code) && <>{codeLabel(state.type, state.code)} · </>}
              Données consolidées au <b>{monthEnd(props.lastMonth)}</b>
            </p>
          </div>
          <div className={fr.cx("fr-col-12", "fr-col-md-5")}>
            <SelectTerritory
              url="territoire"
              label="Changer de territoire"
              href={(option) =>
                href(
                  option
                    ? { code: option.territory.slice(0, 9), type: option.type }
                    : { code: "XXXXX", type: "country" },
                )
              }
            />
          </div>
        </div>
      </div>
      <TerritoryLevels levels={levels.filter((l) => !l.current)} href={(l) => href({ code: l.code, type: l.type })} />
    </>
  );
}
