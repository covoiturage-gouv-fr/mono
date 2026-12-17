import type { ResultInterface as CreateOperatorResultInterface } from "#/pdc/services/dashboard/actions/operators/CreateOperatorAction.ts";
import type { ResultInterface as DeleteOperatorResultInterface } from "#/pdc/services/dashboard/actions/operators/DeleteOperatorAction.ts";
import type {
  OperatorResult,
  ResultInterface as OperatorsResultInterface,
} from "#/pdc/services/dashboard/actions/operators/OperatorsAction.ts";
import type { ResultInterface as UpdateOperatorResultInterface } from "#/pdc/services/dashboard/actions/operators/UpdateOperatorAction.ts";
import {
  CreateOperator as CreateOperatorDataInterface,
  DeleteOperator as DeleteOperatorParamsInterface,
  Operators as OperatorsParamsInterface,
  UpdateOperator,
} from "#/pdc/services/dashboard/dto/Operators.ts";

// Sans `siret`, la colonne n'est pas modifiée.
type UpdateOperatorDataInterface = Omit<UpdateOperator, "siret"> & { siret?: string };

export type {
  CreateOperatorDataInterface,
  CreateOperatorResultInterface,
  DeleteOperatorParamsInterface,
  DeleteOperatorResultInterface,
  OperatorsParamsInterface,
  OperatorsResultInterface,
  UpdateOperatorDataInterface,
  UpdateOperatorResultInterface,
};

export interface OperatorsRepositoryInterface {
  getOperators(params: OperatorsParamsInterface): Promise<OperatorsResultInterface>;
  getOperatorById(id: number): Promise<OperatorResult | null>;
  deleteOperator(params: DeleteOperatorParamsInterface): Promise<DeleteOperatorResultInterface>;
  updateOperator(params: UpdateOperatorDataInterface): Promise<UpdateOperatorResultInterface>;
  createOperator(params: CreateOperatorDataInterface): Promise<CreateOperatorResultInterface>;
}

export abstract class OperatorsRepositoryInterfaceResolver implements OperatorsRepositoryInterface {
  async getOperators(_params: OperatorsParamsInterface): Promise<OperatorsResultInterface> {
    throw new Error();
  }
  async getOperatorById(_id: number): Promise<OperatorResult | null> {
    throw new Error();
  }
  async deleteOperator(_params: DeleteOperatorParamsInterface): Promise<DeleteOperatorResultInterface> {
    throw new Error();
  }
  async updateOperator(_params: UpdateOperatorDataInterface): Promise<UpdateOperatorResultInterface> {
    throw new Error();
  }
  async createOperator(_params: CreateOperatorDataInterface): Promise<CreateOperatorResultInterface> {
    throw new Error();
  }
}
