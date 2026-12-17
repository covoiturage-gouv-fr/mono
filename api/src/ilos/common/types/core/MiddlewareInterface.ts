import type { ContextType, ParamsType, ResultType } from "../call/index.ts";

export type NextFunction = (params: ParamsType, context: ContextType) => Promise<ResultType>;

export interface MiddlewareInterface<T = unknown> {
  process(
    params: ParamsType,
    context: ContextType,
    next?: NextFunction,
    options?: T,
  ): Promise<ResultType>;
}
