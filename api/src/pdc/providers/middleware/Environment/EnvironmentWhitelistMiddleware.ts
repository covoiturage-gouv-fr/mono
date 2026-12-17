import {
  type ContextType,
  middleware,
  type MiddlewareInterface,
  NotFoundException,
  type ParamsType,
  type ResultType,
} from "#/ilos/common/index.ts";
import { env_or_fail } from "#/lib/env/index.ts";
import type { ConfiguredMiddleware } from "../interfaces.ts";

/*
 * Filter call from environment
 */
export class EnvironmentWhitelistMiddleware implements MiddlewareInterface<EnvironmentWhitelistMiddlewareParams> {
  static readonly ilos = middleware();

  async process(
    params: ParamsType,
    context: ContextType,
    next: Function,
    environments: Partial<EnvironmentWhitelistMiddlewareParams>,
  ): Promise<ResultType> {
    const appEnv = env_or_fail("NODE_ENV");

    if (environments.indexOf(appEnv) === -1) {
      throw new NotFoundException("Missing action");
    }

    return next(params, context);
  }
}

export type EnvironmentWhitelistMiddlewareParams = string[];

const alias = "environment.only";

export const environmentWhitelistMiddlewareBinding = [
  alias,
  EnvironmentWhitelistMiddleware,
];

export function environmentWhitelistMiddleware(
  ...params: EnvironmentWhitelistMiddlewareParams
): ConfiguredMiddleware<EnvironmentWhitelistMiddlewareParams> {
  return [alias, params];
}
