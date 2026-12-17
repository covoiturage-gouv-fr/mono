import {
  ConfigInterfaceResolver,
  NotFoundException,
  provider,
  ServiceUnavailableException,
  UnexpectedException,
} from "#/ilos/common/index.ts";

import {
  type CompanyDataSourceProviderInterface,
  CompanyDataSourceProviderInterfaceResolver,
} from "../interfaces/CompanyDataSourceProviderInterface.ts";

import fetcher, { HttpError } from "#/lib/fetcher/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { get } from "#/lib/object/index.ts";
import type { CompanyInterface } from "#/shared/common/interfaces/CompanyInterface2.ts";

const log = taggedLogger("[company]");

export class CompanyDataSourceProvider implements CompanyDataSourceProviderInterface {
  static readonly ilos = provider({
    identifier: CompanyDataSourceProviderInterfaceResolver,
  });
  static readonly inject = [ConfigInterfaceResolver] as const;

  private readonly config: ConfigInterfaceResolver;
  constructor(config: ConfigInterfaceResolver) {
    this.config = config;
  }

  async find(siret: string): Promise<CompanyInterface> {
    try {
      const { url, token, timeout } = this.config.get("dataSource");
      if (!token) {
        throw new UnexpectedException("company data source: APP_INSEE_API_KEY is not set");
      }
      const response = await fetcher.get(`${url}/siret/${siret}`, {
        signal: AbortSignal.timeout(timeout),
        headers: {
          "X-INSEE-Api-Key-Integration": token,
          "Accept": "application/json",
        },
      });

      const data = await response.json() as { message?: string };

      if (data.message) {
        log.warn("company not found upstream");
        throw new NotFoundException("Entreprise introuvable");
      }

      const siren = siret.substring(0, 9);
      const updated_at = get(
        data,
        "etablissement.dateDernierTraitementEtablissement",
        null,
      );

      // l'amont peut renvoyer des champs absents : les null sont persistés tels quels
      return {
        siret,
        siren,
        nic: get(data, "etablissement.nic", null),
        legal_name: get(
          data,
          "etablissement.uniteLegale.denominationUniteLegale",
          null,
        ),
        company_naf_code: this.cleanNaf(get(data, "etablissement.uniteLegale.activitePrincipaleUniteLegale", null) as string | null),
        establishment_naf_code: this.cleanNaf(
          get(data, "etablissement.uniteLegale.activitePrincipaleUniteLegale", null) as string | null,
        ),
        legal_nature_code: get(data, "etablissement.uniteLegale.categorieJuridiqueUniteLegale", null),
        legal_nature_label: get(data, "etablissement.uniteLegale.nomenclatureActivitePrincipaleUniteLegale", null),
        nonprofit_code: null,
        intra_vat: `FR${`0${((parseInt(siren, 10) % 97) * 3 + 12) % 97}${siren}`.substr(-11)}`,
        address: [
          "etablissement.adresseEtablissement.numeroVoieEtablissement",
          "etablissement.adresseEtablissement.typeVoieEtablissement",
          "etablissement.adresseEtablissement.libelleVoieEtablissement",
          "etablissement.adresseEtablissement.codePostalEtablissement",
          "etablissement.adresseEtablissement.libelleCommuneEtablissement",
        ]
          .map((k) => get(data, k, ""))
          .join(" "),
        address_street: get(data, "etablissement.adresseEtablissement.libelleVoieEtablissement", null),
        address_postcode: get(data, "etablissement.adresseEtablissement.codePostalEtablissement", null),
        address_cedex: get(data, "etablissement.adresseEtablissement.libelleCedexEtablissement", null),
        address_city: get(data, "etablissement.adresseEtablissement.libelleCommuneEtablissement", null),
        headquarter: (get(data, "etablissement.etablissementSiege", null) as boolean | null) === true,
        updated_at: updated_at ? new Date(updated_at as string) : null,
      } as unknown as CompanyInterface;
    } catch (e) {
      log.error("fetch failed", { error: errorCode(e) });
      if ((e instanceof DOMException && e.name === "TimeoutError") || (e instanceof HttpError && e.status !== 404)) {
        throw new ServiceUnavailableException();
      }
      throw e;
    }
  }

  private cleanNaf(str: string | null): string | null {
    if (str === null) return null;
    return str.replace(/[^A-Z0-9]/g, "");
  }
}
