import {
  type ContextType,
  ForbiddenException,
  middleware,
  type MiddlewareInterface,
  type NextFunction,
  type ParamsType,
  type ResultType,
} from "#/ilos/common/index.ts";
import { get } from "#/lib/object/index.ts";
import type { ConfiguredMiddleware } from "../interfaces.ts";

/*
 * Filter call from channel service
 */
export class ChannelServiceBlacklistMiddleware implements MiddlewareInterface<ChannelServiceBlacklistMiddlewareParams> {
  static readonly ilos = middleware();

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
    config: ChannelServiceBlacklistMiddlewareParams,
  ): Promise<ResultType> {
    const service = get(context, "channel.service", "") as string;
    if (config.indexOf(service) >= 0) {
      throw new ForbiddenException(`Service is not reachable from ${service}`);
    }
    return next(params, context);
  }
}

export type ChannelServiceBlacklistMiddlewareParams = string[];

const alias = "channel_service.except";

export const channelServiceBlacklistMiddlewareBinding = [
  alias,
  ChannelServiceBlacklistMiddleware,
];

export function channelServiceBlacklistMiddleware(
  ...params: ChannelServiceBlacklistMiddlewareParams
): ConfiguredMiddleware<ChannelServiceBlacklistMiddlewareParams> {
  return [alias, params];
}
