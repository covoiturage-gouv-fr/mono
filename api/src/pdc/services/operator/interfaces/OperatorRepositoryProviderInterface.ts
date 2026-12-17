import type { OperatorDbInterface } from "../contracts/common/interfaces/OperatorDbInterface.ts";
import type { OperatorInterface } from "../contracts/common/interfaces/OperatorInterface.ts";
import type { OperatorListInterface } from "../contracts/common/interfaces/OperatorListInterface.ts";
import type { ResultInterface as FindBySiretResultInterface } from "../contracts/findbyuuid.contract.ts";
export interface OperatorRepositoryProviderInterface {
  find(id: number): Promise<OperatorDbInterface | undefined>;
  quickFind(
    _id: number,
    withThumbnail: boolean,
  ): Promise<
    { uuid: string; name: string; support: string; thumbnail?: string }
  >;
  all(): Promise<OperatorListInterface[]>;
  create(data: OperatorInterface): Promise<OperatorDbInterface>;
  delete(_id: number): Promise<void>;
  patch(id: number, patch: OperatorPatch): Promise<OperatorDbInterface>;
  update(data: OperatorDbInterface): Promise<OperatorDbInterface>;
  patchThumbnail(operator_id: number, base64Thumbnail: string): Promise<void>;
}

export type OperatorPatch = { thumbnail?: string | null; [k: string]: unknown };

export abstract class OperatorRepositoryProviderInterfaceResolver implements OperatorRepositoryProviderInterface {
  async find(
    _id: number,
    _withThumbnail?: boolean,
  ): Promise<OperatorDbInterface> {
    throw new Error("Not implemented");
  }

  public async patchThumbnail(
    _operator_id: number,
    _base64Thumbnail: string,
  ): Promise<void> {
    throw new Error("Not implemented");
  }

  async quickFind(
    _id: number,
    _withThumbnail: boolean,
  ): Promise<
    { uuid: string; name: string; support: string; thumbnail?: string }
  > {
    throw new Error("Not implemented");
  }

  async findByUuid(_siret: string[]): Promise<FindBySiretResultInterface> {
    throw new Error("Not implemented");
  }

  async all(): Promise<OperatorListInterface[]> {
    throw new Error("Not implemented");
  }
  async create(_data: OperatorInterface): Promise<OperatorDbInterface> {
    throw new Error("Not implemented");
  }
  async delete(_id: number): Promise<void> {
    throw new Error("Not implemented");
  }
  async patch(
    _id: number,
    _patch: OperatorPatch,
  ): Promise<OperatorDbInterface> {
    throw new Error("Not implemented");
  }
  async update(_data: OperatorDbInterface): Promise<OperatorDbInterface> {
    throw new Error("Not implemented");
  }
}
