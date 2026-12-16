import type { RegisterHookInterface, ServiceContainerInterface } from "@/ilos/common/index.ts";
import { ConfigInterfaceResolver, extension } from "@/ilos/common/index.ts";
import { get } from "@/lib/object/index.ts";

export class ConfigStore extends ConfigInterfaceResolver {
  protected config: { [k: string]: any };
  constructor(config: { [k: string]: any }) {
    super();
    this.config = config;
  }

  override get(key: string, fallback?: any): any {
    if (fallback === undefined && get(this.config, key) === undefined) {
      throw new Error(`Unknown config key '${key}'`);
    }

    return get(this.config, key, fallback);
  }
}

export class Config implements RegisterHookInterface {
  static readonly ilos = extension({
    name: "config",
    autoload: true,
  });

  protected readonly params: { [k: string]: any };
  constructor(params: { [k: string]: any } = {}) {
    this.params = params;
  }

  async register(serviceContainer: ServiceContainerInterface) {
    serviceContainer.getContainer().bind(ConfigInterfaceResolver)
      .toConstantValue(new ConfigStore(this.params));
  }
}
