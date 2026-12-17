import {
  type ContextType,
  middleware,
  type MiddlewareInterface,
  type ParamsType,
  type ResultType,
  ValidatorInterfaceResolver,
} from "#/ilos/common/index.ts";
import type { NextFunction } from "#/ilos/common/index.ts";

export class ValidatorMiddleware implements MiddlewareInterface {
  static readonly ilos = middleware();
  static readonly inject = [ValidatorInterfaceResolver] as const;

  private validator: ValidatorInterfaceResolver;
  constructor(validator: ValidatorInterfaceResolver) {
    this.validator = validator;
  }

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
    schema: string,
  ): Promise<ResultType> {
    await this.validator.validate(params, schema);
    return next(params, context);
  }
}
