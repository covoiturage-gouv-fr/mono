import type { ExtensionConfigurationType } from "./types/core/ExtensionInterface.ts";
import { extensionConfigurationMetadataKey } from "./types/core/ExtensionInterface.ts";
import type { IdentifierType } from "./types/container/index.ts";
import { HandlerMeta } from "./types/handler/index.ts";
import type { RouteParams } from "./types/router/index.ts";
import type { HandlerConfigType, MiddlewareConfigType, SingleMiddlewareConfigType } from "./types/handler/index.ts";
import type { CommandOptions } from "./types/command/CommandInterface.ts";

export type IlosKind =
  | "handler"
  | "provider"
  | "middleware"
  | "command"
  | "injectable"
  | "serviceProvider"
  | "kernel"
  | "extension";

export type IlosMeta = { kind: IlosKind; [key: string]: any };

type Annotated = { ilos?: IlosMeta; inject?: readonly IdentifierType[] };

const R = Reflect as any;
const legacy = (key: unknown, target: unknown) =>
  typeof R.getMetadata === "function" ? R.getMetadata(key, target) : undefined;
const legacyHas = (key: unknown, target: unknown) =>
  typeof R.hasMetadata === "function" ? R.hasMetadata(key, target) : false;

function ownIlos(ctor: unknown, key: string): { found: boolean; value?: any } {
  for (let c = ctor as any; typeof c === "function" && c !== Function.prototype; c = Object.getPrototypeOf(c)) {
    if (Object.hasOwn(c, "ilos") && c.ilos && key in c.ilos) {
      return { found: true, value: c.ilos[key] };
    }
  }
  return { found: false };
}

// Per key, the nearest class of the prototype chain declaring it wins (Reflect.getMetadata semantics).
export function readIlos(ctor: unknown, key: string): any {
  const { found, value } = ownIlos(ctor, key);
  return found ? value : legacy(Symbol.for(`extension:${key}`), ctor);
}

export function hasIlos(ctor: unknown, key: string): boolean {
  return ownIlos(ctor, key).found || legacyHas(Symbol.for(`extension:${key}`), ctor);
}

export function readHandlerMeta(ctor: unknown): {
  service: string;
  method: string;
  version: string;
  local: boolean;
  middlewares: SingleMiddlewareConfigType[];
  apiRoute?: RouteParams;
} {
  if (ownIlos(ctor, "kind").value === "handler") {
    const [service, method, version, local, middlewares, apiRoute] = [
      "service",
      "method",
      "version",
      "local",
      "middlewares",
      "apiRoute",
    ].map((key) => readIlos(ctor, key));
    return { service, method, version, local, middlewares, apiRoute };
  }
  return {
    service: legacy(HandlerMeta.SERVICE, ctor),
    method: legacy(HandlerMeta.METHOD, ctor),
    version: legacy(HandlerMeta.VERSION, ctor),
    local: legacy(HandlerMeta.LOCAL, ctor),
    middlewares: legacy(HandlerMeta.MIDDLEWARES, ctor),
    apiRoute: legacy(HandlerMeta.API_ROUTE, ctor),
  };
}

export function readExtensionConfig(ctor: unknown): ExtensionConfigurationType | undefined {
  if (ownIlos(ctor, "kind").value === "extension") {
    const { kind: _kind, name, ...config } = (ctor as Annotated).ilos as IlosMeta;
    return {
      override: false,
      autoload: false,
      require: [],
      ...config,
      name,
      key: Symbol.for(`container:${name}`),
    };
  }
  return legacy(extensionConfigurationMetadataKey, ctor);
}

export function hasPostConstruct(ctor: unknown): boolean {
  const kind = ownIlos(ctor, "kind");
  return kind.found ? kind.value === "provider" : legacyHas("post_construct", ctor);
}

export function injectTokens(ctor: unknown): readonly IdentifierType[] {
  const declared = (ctor as Annotated).inject;
  if (declared) return declared;
  const tokens = [...(legacy("design:paramtypes", ctor) ?? [])];
  const tagged = legacy("inversify:tagged", ctor) ?? {};
  for (const [index, metadata] of Object.entries(tagged) as [string, { key: string; value: IdentifierType }[]][]) {
    const inject = metadata.find((m) => m.key === "inject");
    if (inject) tokens[Number(index)] = inject.value;
  }
  return tokens;
}

export const proxy = Symbol.for("PROXY");
export const router = Symbol.for("ROUTER");
export const children = Symbol.for("CHILDREN");

type Config = { [key: string]: any };

export function handler(config: HandlerConfigType & MiddlewareConfigType & Config): IlosMeta {
  return {
    method: "*",
    version: "latest",
    local: true,
    middlewares: [],
    ...config,
    kind: "handler",
  };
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
