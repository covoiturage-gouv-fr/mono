import {
  type ContextType,
  middleware,
  type MiddlewareInterface,
  type ParamsType,
  type ResultType,
  ValidatorInterfaceResolver,
} from "#/ilos/common/index.ts";
import type { NextFunction } from "#/ilos/common/index.ts";
import { isAtLeastV3_5 } from "../contracts/apiVersion.ts";

export type VersionedSchemas = { default: string; v3_5: string };

export class VersionedValidatorMiddleware implements MiddlewareInterface {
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
    schemas: VersionedSchemas,
  ): Promise<ResultType> {
    const schema = isAtLeastV3_5(context.call?.api_version_range) ? schemas.v3_5 : schemas.default;
    await this.validator.validate(params, schema);
    return next(params, context);
  }
}
