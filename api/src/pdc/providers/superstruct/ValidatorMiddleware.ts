import {
  type ContextType,
  InvalidParamsException,
  middleware,
  type MiddlewareInterface,
  type ParamsType,
  type ResultType,
  UnexpectedException,
} from "#/ilos/common/index.ts";
import { validate } from "#/lib/superstruct/index.ts";
import type { NextFunction } from "#/ilos/common/index.ts";
import { type Struct, StructError } from "superstruct";

export class ValidatorMiddleware implements MiddlewareInterface {
  static readonly ilos = middleware();

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
    schema: Struct<unknown>,
  ): Promise<ResultType> {
    try {
      const [err, data] = validate(params, schema, { coerce: true });
      if (err) {
        throw err;
      }
      return next(data, context);
    } catch (e) {
      if (e instanceof StructError) {
        throw new InvalidParamsException(e.failures().map((f) => `${f.path} : ${f.message}`));
      }
      throw new UnexpectedException(`Validator has not been properly configured : ${JSON.stringify(schema)}`);
    }
  }
}
