import type { NextFunction } from "express";
import type { ContextType, ParamsType, ResultType } from "../call/index.ts";

export interface MiddlewareInterface<T = unknown> {
  process(
    params: ParamsType,
    context: ContextType,
    next?: NextFunction,
    options?: T,
  ): Promise<ResultType>;
}
