import type { CommandOptions } from "./types/command/CommandInterface.ts";
import type { IdentifierType } from "./types/container/index.ts";
import type { ExtensionConfigurationType } from "./types/core/ExtensionInterface.ts";
import type { HandlerConfigType, MiddlewareConfigType, SingleMiddlewareConfigType } from "./types/handler/index.ts";
import type { RouteParams } from "./types/router/index.ts";

/**
 * ILOS metadata lives in static fields instead of decorators:
 *
 *   class StatsAction extends AbstractAction {
 *     static readonly ilos = handler({ service: "honor", method: "stats" });
 *     static readonly inject = [HonorRepositoryInterfaceResolver] as const;
 *     constructor(private pg: HonorRepositoryInterfaceResolver) {}
 *   }
 *
 * `inject` lists the constructor dependency tokens, in order (omitted when there is none).
 */
export type IlosKind =
  | "handler"
  | "provider"
  | "middleware"
  | "command"
  | "injectable"
  | "serviceProvider"
  | "kernel"
  | "extension";

type Config = { [key: string]: unknown };
export type IlosMeta = Config & { kind: IlosKind };
type Annotated = { ilos?: IlosMeta; inject?: readonly IdentifierType[] };

export const proxy = Symbol.for("PROXY");
export const router = Symbol.for("ROUTER");
export const children = Symbol.for("CHILDREN");

export function handler(config: HandlerConfigType & MiddlewareConfigType & Config): IlosMeta {
  return { method: "*", version: "latest", local: true, middlewares: [], ...config, kind: "handler" };
}

export function provider(config: Config = {}): IlosMeta {
  return { ...config, kind: "provider" };
}

export function serviceProvider(config: Config): IlosMeta {
  return { ...config, kind: "serviceProvider" };
}

export function kernel(config: Config): IlosMeta {
  return { ...config, kind: "kernel" };
}

export function command(config: CommandOptions): IlosMeta {
  return { ...config, kind: "command" };
}

export function extension(config: Omit<ExtensionConfigurationType, "key">): IlosMeta {
  return { ...config, kind: "extension" };
}

export function middleware(): IlosMeta {
  return { kind: "middleware" };
}

export function injectable(): IlosMeta {
  return { kind: "injectable" };
}

export function lib(): IlosMeta {
  return { kind: "injectable" };
}

function find(ctor: unknown, key: string): { found: boolean; value?: unknown } {
  for (let c = ctor; typeof c === "function" && c !== Function.prototype; c = Object.getPrototypeOf(c)) {
    const meta = Object.hasOwn(c, "ilos") ? (c as Annotated).ilos : undefined;
    if (meta && Object.hasOwn(meta, key)) return { found: true, value: meta[key] };
  }
  return { found: false };
}

// Per key, the nearest class of the prototype chain declaring it wins, as Reflect.getMetadata did.
export function readIlos<T = unknown>(ctor: unknown, key: string): T | undefined {
  return find(ctor, key).value as T | undefined;
}

export function hasIlos(ctor: unknown, key: string): boolean {
  return find(ctor, key).found;
}

export function readHandlerMeta(ctor: unknown): {
  service: string;
  method: string;
  version: string;
  local: boolean;
  middlewares: SingleMiddlewareConfigType[];
  apiRoute?: RouteParams;
} {
  return {
    service: readIlos<string>(ctor, "service")!,
    method: readIlos<string>(ctor, "method")!,
    version: readIlos<string>(ctor, "version")!,
    local: readIlos<boolean>(ctor, "local")!,
    middlewares: readIlos<SingleMiddlewareConfigType[]>(ctor, "middlewares")!,
    apiRoute: readIlos<RouteParams>(ctor, "apiRoute"),
  };
}

export function readExtensionConfig(ctor: unknown): ExtensionConfigurationType | undefined {
  if (readIlos(ctor, "kind") !== "extension") return undefined;
  const { kind: _kind, ...config } = (ctor as Annotated).ilos!;
  const name = config.name as string;
  return { override: false, autoload: false, require: [], ...config, name, key: Symbol.for(`container:${name}`) };
}

export function hasPostConstruct(ctor: unknown): boolean {
  return readIlos(ctor, "kind") === "provider";
}

export function injectTokens(ctor: unknown): readonly IdentifierType[] {
  return (ctor as Annotated).inject ?? [];
}
