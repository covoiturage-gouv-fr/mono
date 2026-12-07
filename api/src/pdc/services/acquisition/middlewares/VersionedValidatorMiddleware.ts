import {
  ContextType,
  middleware,
  MiddlewareInterface,
  ParamsType,
  ResultType,
  ValidatorInterfaceResolver,
} from "@/ilos/common/index.ts";
import { NextFunction } from "dep:express";
import { isV3_5Only } from "../contracts/apiVersion.ts";

export type VersionedSchemas = { default: string; v3_5: string };

@middleware()
export class VersionedValidatorMiddleware implements MiddlewareInterface {
  constructor(private validator: ValidatorInterfaceResolver) {}

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
    schemas: VersionedSchemas,
  ): Promise<ResultType> {
    const schema = isV3_5Only(context.call?.api_version_range) ? schemas.v3_5 : schemas.default;
    await this.validator.validate(params, schema);
    return next(params, context);
  }
}
