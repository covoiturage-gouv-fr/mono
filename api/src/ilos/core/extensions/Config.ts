import type { RegisterHookInterface, ServiceContainerInterface } from "#/ilos/common/index.ts";
import { ConfigInterfaceResolver, extension } from "#/ilos/common/index.ts";
import { get } from "#/lib/object/index.ts";

export class ConfigStore extends ConfigInterfaceResolver {
  protected config: { [k: string]: unknown };
  constructor(config: { [k: string]: unknown }) {
    super();
    this.config = config;
  }

  // deno-lint-ignore no-explicit-any -- aligné sur ConfigInterface
  override get<T = any>(key: string, fallback?: T): T {
    if (fallback === undefined && get(this.config, key) === undefined) {
      throw new Error(`Unknown config key '${key}'`);
    }

    return get(this.config, key, fallback) as T;
  }
}

export class Config implements RegisterHookInterface {
  static readonly ilos = extension({
    name: "config",
    autoload: true,
  });

  protected readonly params: { [k: string]: unknown };
  constructor(params: { [k: string]: unknown } = {}) {
    this.params = params;
  }

  async register(serviceContainer: ServiceContainerInterface) {
    serviceContainer.getContainer().bind(ConfigInterfaceResolver)
      .toConstantValue(new ConfigStore(this.params));
  }
}
