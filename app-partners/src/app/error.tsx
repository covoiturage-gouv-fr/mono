"use client";
/* eslint-disable @typescript-eslint/no-unsafe-member-access */
import { Config } from "@/config";
import Button from "@codegouvfr/react-dsfr/Button";
import ovoidSvg from "@codegouvfr/react-dsfr/dsfr/artwork/background/ovoid.svg";
import technicalErrorSvg from "@codegouvfr/react-dsfr/dsfr/artwork/pictograms/system/technical-error.svg";
import Link from "next/link";

export default function ErrorPage({ reset }: { error: Error & { digest?: string }; reset: () => void }) {
  return (
    <main role="main" id="content">
      <div className="fr-container">
        <div className="fr-my-7w fr-mt-md-12w fr-mb-md-10w fr-grid-row fr-grid-row--gutters fr-grid-row--middle fr-grid-row--center">
          <div className="fr-py-0 fr-col-12 fr-col-md-6">
            <h1>Une erreur inattendue s’est produite</h1>
            <p className="fr-text--sm fr-mb-3w">Erreur technique</p>
            <p className="fr-text--lead fr-mb-5w">Rechargez la page. Si le problème persiste, contactez-nous.</p>
            <ul className="fr-btns-group-icons-right fr-btns-group--inline-md">
              <li>
                <Button onClick={reset}>Réessayer</Button>
              </li>
              <li>
                <Link className="fr-btn fr-btn--secondary" href="/">
                  Page d’accueil
                </Link>
              </li>
              <li>
                <Button
                  priority="tertiary"
                  iconId="fr-icon-mail-line"
                  iconPosition="right"
                  linkProps={{
                    "aria-label": "Nous contacter - mailto",
                    href: `mailto:${Config.get<string>("contact.email")}`,
                  }}
                >
                  Contactez-nous
                </Button>
              </li>
            </ul>
          </div>
          <div className="fr-col-12 fr-col-md-3 fr-col-offset-md-1 fr-px-6w fr-px-md-0 fr-py-0">
            <svg
              xmlns="http://www.w3.org/2000/svg"
              className="fr-responsive-img fr-artwork"
              aria-hidden="true"
              width="160"
              height="200"
              viewBox="0 0 160 200"
            >
              <use className="fr-artwork-motif" href={`${ovoidSvg.src}#artwork-motif`}></use>
              <use className="fr-artwork-background" href={`${ovoidSvg.src}#artwork-background`}></use>
              <g transform="translate(40, 60)">
                <use className="fr-artwork-decorative" href={`${technicalErrorSvg.src}#artwork-decorative`}></use>
                <use className="fr-artwork-minor" href={`${technicalErrorSvg.src}#artwork-minor`}></use>
                <use className="fr-artwork-major" href={`${technicalErrorSvg.src}#artwork-major`}></use>
              </g>
            </svg>
          </div>
        </div>
      </div>
    </main>
  );
}
