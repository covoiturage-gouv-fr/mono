import {
  type ContextType,
  ForbiddenException,
  middleware,
  type MiddlewareInterface,
  type NextFunction,
  type ParamsType,
  type ResultType,
} from "#/ilos/common/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import { get } from "#/lib/object/index.ts";
import type { ConfiguredMiddleware } from "../interfaces.ts";

const log = taggedLogger("[kernel]");

/*
 * Filter call from channel service
 */
export class ChannelServiceWhitelistMiddleware implements MiddlewareInterface<ChannelServiceWhitelistMiddlewareParams> {
  static readonly ilos = middleware();

  async process(
    params: ParamsType,
    context: ContextType,
    next: NextFunction,
    config: ChannelServiceWhitelistMiddlewareParams,
  ): Promise<ResultType> {
    const service = get(context, "channel.service", "") as string;
    if (config.indexOf(service) < 0) {
      log.warn("service refused", { service });
      throw new ForbiddenException(`Service is not reachable from ${service}`);
    }
    return next(params, context);
  }
}

export type ChannelServiceWhitelistMiddlewareParams = string[];

const alias = "channel_service.only";

export const channelServiceWhitelistMiddlewareBinding = [
  alias,
  ChannelServiceWhitelistMiddleware,
];

export function channelServiceWhitelistMiddleware(
  ...params: ChannelServiceWhitelistMiddlewareParams
): ConfiguredMiddleware<ChannelServiceWhitelistMiddlewareParams> {
  return [alias, params];
}
