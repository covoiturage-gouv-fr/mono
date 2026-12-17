import {
  type ContainerInterface,
  type ExtensionConfigurationType,
  type ExtensionInterface,
  type FactoryType,
  hasIlos,
  type NewableType,
  readExtensionConfig,
  readIlos,
  type ServiceContainerInterface,
} from "#/ilos/common/index.ts";
import { DependencyTree } from "../helpers/DependencyTree.ts";

export class ExtensionRegistry {
  static readonly key: symbol = Symbol.for("extensions");
  protected serviceContainer: ServiceContainerInterface;
  protected registry: Map<symbol, ExtensionConfigurationType> = new Map();
  protected container: ContainerInterface;

  constructor(serviceContainer: ServiceContainerInterface) {
    this.serviceContainer = serviceContainer;
    this.container = serviceContainer.getContainer();
  }

  importFromParent() {
    let extensions: ExtensionConfigurationType[] = [];
    try {
      extensions = this.container.getAll<ExtensionConfigurationType>(ExtensionRegistry.key);
    } catch (_e) { /* aucune extension enregistrée */ }

    extensions.forEach((config) => {
      this.registry.set(config.key as symbol, config);
    });
  }

  all(): ExtensionConfigurationType[] {
    try {
      return Array.from(this.registry.values());
    } catch {
      return [];
    }
  }

  get(): ExtensionConfigurationType[] {
    const isConfigured = (name: string): boolean => hasIlos(this.serviceContainer.constructor, name);

    const tree = new DependencyTree();
    this.all()
      .filter((config: ExtensionConfigurationType) =>
        config.autoload ||
        isConfigured(config.name)
      )
      .map((config) => ({
        ...config,
        require: config.require &&
          config.require.map((extensionConstructor) => this.getExtensionConfig(extensionConstructor).key),
      }))
      .forEach((cfg) => cfg.key && cfg.require && tree.add(cfg.key, cfg, cfg.require));

    return tree.resolve() as ExtensionConfigurationType[];
  }

  register(extensionConstructor: NewableType<ExtensionInterface>) {
    const config = this.getExtensionConfig(extensionConstructor);

    if (this.container.isBound(config.key)) {
      if (!config.override) {
        return;
      }
      try {
        this.container.unbind(config.key);
      } catch {
        // do nothing, identifier is bound on parent
      }
      this.registry.delete(config.key);
    }

    this.container.bind(config.key).toFactory(() => (cfg: unknown) => new extensionConstructor(cfg));
    this.container.bind(ExtensionRegistry.key).toConstantValue(config);
    this.registry.set(config.key as symbol, config);
  }

  protected getExtensionConfig(
    extensionConstructor: NewableType<ExtensionInterface>,
  ): ExtensionConfigurationType & { key: symbol } {
    const config = readExtensionConfig(extensionConstructor);
    if (!config?.key) {
      throw new Error(
        `Wrong configuration for extension ${extensionConstructor}`,
      );
    }
    return config as ExtensionConfigurationType & { key: symbol };
  }

  apply() {
    const extensions = this.get();
    for (const extensionConfig of extensions) {
      const extensionCtorConfig = readIlos(this.serviceContainer.constructor, extensionConfig.name);

      if (!extensionConfig.autoload && extensionCtorConfig === undefined) {
        throw new Error(
          `Missing config for extension ${extensionConfig.name}`,
        );
      }

      if (!extensionConfig.key) {
        throw new Error(`Missing key for extension ${extensionConfig.name}`);
      }

      const extension = this.container.get<FactoryType<ExtensionInterface>>(
        extensionConfig.key,
      )(extensionCtorConfig);
      this.serviceContainer.registerHooks(extension);
    }
  }
}
