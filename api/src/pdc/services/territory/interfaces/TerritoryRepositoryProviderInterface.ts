import type {
  ParamsInterface as CreateParamsInterface,
  ResultInterface as CreateResultInterface,
} from "#/pdc/services/territory/contracts/create.contract.ts";
import type { ResultInterface as ListResultInterface } from "#/pdc/services/territory/contracts/list.contract.ts";
import type { TerritoryListParams } from "./../actions/group/ListTerritoryActionV2.ts";

export type { CreateParamsInterface, CreateResultInterface, ListResultInterface };
export interface TerritoryRepositoryProviderInterface {
  list(params: TerritoryListParams): Promise<ListResultInterface>;
  create(data: CreateParamsInterface): Promise<CreateResultInterface>;
  delete(_id: number): Promise<void>;
}

export abstract class TerritoryRepositoryProviderInterfaceResolver implements TerritoryRepositoryProviderInterface {
  async list(_params: TerritoryListParams): Promise<ListResultInterface> {
    throw new Error();
  }

  async create(_data: CreateParamsInterface): Promise<CreateResultInterface> {
    throw new Error();
  }

  async delete(_id: number): Promise<void> {
    throw new Error();
  }
}
