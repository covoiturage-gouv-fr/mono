import type { OperatorDbInterface } from "../contracts/common/interfaces/OperatorDbInterface.ts";
import type { ResultInterface as FindBySiretResultInterface } from "../contracts/findbyuuid.contract.ts";
export interface OperatorRepositoryProviderInterface {
  find(id: number): Promise<OperatorDbInterface | undefined>;
}

export abstract class OperatorRepositoryProviderInterfaceResolver implements OperatorRepositoryProviderInterface {
  async find(
    _id: number,
    _withThumbnail?: boolean,
  ): Promise<OperatorDbInterface> {
    throw new Error("Not implemented");
  }

  async findByUuid(_siret: string[]): Promise<FindBySiretResultInterface> {
    throw new Error("Not implemented");
  }
}
