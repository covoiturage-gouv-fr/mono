"use client";
import SelectTerritory from "@/components/observatoire/SelectTerritory";
import { castPerimeterType } from "@/helpers/search";
import { codeLabel, finDeMois, TerritoireUrlState } from "@/helpers/territoireUrl";
import { fr } from "@codegouvfr/react-dsfr";
import Alert from "@codegouvfr/react-dsfr/Alert";
import Badge from "@codegouvfr/react-dsfr/Badge";
import Breadcrumb from "@codegouvfr/react-dsfr/Breadcrumb";
import Link from "next/link";

export default function TerritoireHeader(props: {
  name: string;
  loading: boolean;
  state: TerritoireUrlState;
  dernierMois: string;
  href: (change?: Partial<TerritoireUrlState>) => string;
}) {
  const { state, href } = props;
  return (
    <div className={fr.cx("fr-pt-2w")}>
      <Breadcrumb
        className={fr.cx("fr-mb-3w")}
        homeLinkProps={{ href: "/" }}
        segments={[{ label: "Observatoire", linkProps: { href: "/observatoire/territoire/" } }]}
        currentPageLabel={props.loading ? "…" : props.name}
      />
      <Alert
        className={fr.cx("fr-mb-3w")}
        severity="info"
        small
        description={
          <>
            <b>
              Ces chiffres ne couvrent que les trajets passés par une plateforme de covoiturage,
              soit environ 4 % du covoiturage.
            </b>{" "}
            Les trajets anormaux ou frauduleux sont exclus.{" "}
            <Link href={href({ vue: "donnees" })} scroll={false}>
              En savoir plus sur les données
            </Link>
          </>
        }
      />
      <div className={fr.cx("fr-grid-row", "fr-grid-row--gutters", "fr-grid-row--middle")}>
        <div className={fr.cx("fr-col-12", "fr-col-md-7")}>
          <h1 className={fr.cx("fr-mb-1w")}>
            {props.loading ? "…" : props.name}{" "}
            <Badge as="span" severity="info" small noIcon>
              Périmètre : {castPerimeterType(state.type)}
            </Badge>
          </h1>
          <p className={fr.cx("fr-text--sm", "fr-mb-0")}>
            {codeLabel(state.type, state.code) && <>{codeLabel(state.type, state.code)} · </>}
            Données consolidées au <b>{finDeMois(props.dernierMois)}</b>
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
  );
}
