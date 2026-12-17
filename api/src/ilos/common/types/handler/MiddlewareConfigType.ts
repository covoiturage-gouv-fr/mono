export type SingleMiddlewareConfigType = [string, unknown] | string;

export type MiddlewareConfigType = {
  middlewares?: SingleMiddlewareConfigType[];
};
