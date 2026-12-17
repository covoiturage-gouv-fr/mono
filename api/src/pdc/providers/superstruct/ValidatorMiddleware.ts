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
import { Struct } from "superstruct";

// superstruct cite la valeur reçue : bornée pour ne pas renvoyer un corps entier au client.
const MAX_MESSAGE = 256;
const truncate = (m: string) => m.length > MAX_MESSAGE ? `${m.slice(0, MAX_MESSAGE - 1)}…` : m;

export class ValidatorMiddleware implements MiddlewareInterface {
  static readonly ilos = middleware();

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
    schema: Struct<unknown>,
  ): Promise<ResultType> {
    if (!(schema instanceof Struct)) {
      throw new UnexpectedException(`Validator has not been properly configured : ${JSON.stringify(schema)}`);
    }
    let failures: string[] | undefined;
    let data: unknown;
    try {
      const [err, value] = validate(params, schema, { coerce: true });
      failures = err?.failures().map((f) => truncate(`${f.path} : ${f.message}`));
      data = value;
    } catch {
      // Coercer ou affichage de la valeur en échec : entrée client, jamais une erreur serveur.
      failures = ["Invalid params"];
    }
    if (failures) throw new InvalidParamsException(failures);
    return next(data as ParamsType, context);
  }
}
