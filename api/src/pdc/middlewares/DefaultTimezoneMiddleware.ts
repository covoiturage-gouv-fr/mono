import { defaultTimezone } from "#/config/time.ts";
import { type ContextType, middleware } from "#/ilos/common/index.ts";
import type { Timezone } from "#/pdc/providers/validator/types.ts";
import type { NextFunction } from "#/ilos/common/index.ts";

/**
 * Set the params.tz property to the default time zone
 * if it is not already set.
 */
export class DefaultTimezoneMiddleware<TParams extends { tz: Timezone }> {
  static readonly ilos = middleware();

  async process(
    params: TParams,
    context: ContextType,
    next: NextFunction,
  ): Promise<unknown> {
    if (!params.tz) {
      params.tz = defaultTimezone;
    }

    return next(params, context);
  }
}
