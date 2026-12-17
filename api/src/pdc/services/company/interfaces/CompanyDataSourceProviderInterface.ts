import type { CompanyInterface } from "#/shared/common/interfaces/CompanyInterface2.ts";

export interface CompanyDataSourceProviderInterface {
  find(siret: string): Promise<CompanyInterface>;
}

export abstract class CompanyDataSourceProviderInterfaceResolver implements CompanyDataSourceProviderInterface {
  async find(_siret: string): Promise<CompanyInterface> {
    throw new Error();
  }
}
