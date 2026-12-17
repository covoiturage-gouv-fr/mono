import type { ProviderInterface } from "../index.ts";

export interface ConfigInterface extends ProviderInterface {
  // deno-lint-ignore no-explicit-any -- les appelants lisent la config sans type explicite
  get<T = any>(key: string, fallback?: T): T;
}

export abstract class ConfigInterfaceResolver implements ConfigInterface {
  // deno-lint-ignore no-explicit-any -- aligné sur ConfigInterface
  get<T = any>(_key: string, _fallback?: T): T {
    throw new Error();
  }
}
