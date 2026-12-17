import {
  type ContextType,
  middleware,
  type MiddlewareInterface,
  type NextFunction,
  type ParamsType,
  type ResultType,
} from "#/ilos/common/index.ts";
import { set } from "#/lib/object/index.ts";
import type { ConfiguredMiddleware } from "../interfaces.ts";

/*
 * Delete properties from model or array of models on output of handler
 */
export class ContentBlacklistMiddleware implements MiddlewareInterface<ContentBlacklistMiddlewareParams> {
  static readonly ilos = middleware();

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
    config: ContentBlacklistMiddlewareParams,
  ): Promise<ResultType> {
    const result = await next(params, context);
    const isArray = Array.isArray(result);
    let data = result;

    if (!isArray) {
      data = [data];
    }

    const configKeys = config
      .map((k: string) => k.split("."))
      .reduce((acc: object, keys: string[]) => {
        set(acc, keys, true);
        return acc;
      }, {});

    data = this.blacklist(data, configKeys);

    return isArray ? data : data[0];
  }

  protected blacklist(model: unknown, keys: KeyTree): unknown {
    if (Array.isArray(model)) {
      return model.map((m) => this.blacklist(m, keys));
    }

    const source = model as KeyTree;
    const result: KeyTree = {};
    (Reflect.ownKeys(source) as string[]).map((key) => {
      const keyValue = keys[key];
      if (!keyValue) {
        result[key] = source[key];
      } else if (typeof keyValue === "object" && "*" in keyValue) {
        result[key] = this.blacklist(source[key], (keyValue as KeyTree)["*"] as KeyTree);
      }
    });
    return result;
  }
}

type KeyTree = Record<string, unknown>;

export type ContentBlacklistMiddlewareParams = string[];

const alias = "content.except";

export const contentBlacklistMiddlewareBinding = [
  alias,
  ContentBlacklistMiddleware,
];

export function contentBlacklistMiddleware(
  ...params: ContentBlacklistMiddlewareParams
): ConfiguredMiddleware<ContentBlacklistMiddlewareParams> {
  return [alias, params];
}
