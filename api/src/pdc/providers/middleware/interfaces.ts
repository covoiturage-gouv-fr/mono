export type UnconfiguredMiddleware = string;
export type ConfiguredMiddleware<P = unknown> = [string, P];
export type ListOfConfiguredMiddlewares<P = unknown> = ConfiguredMiddleware<P>[];
