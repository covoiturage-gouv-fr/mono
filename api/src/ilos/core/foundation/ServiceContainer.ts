import {
  children as childrenSymbol,
  type ContainerInterface,
  type DestroyHookInterface,
  type ExtensionInterface,
  type IdentifierType,
  type InitHookInterface,
  type NewableType,
  readIlos,
  type RegisterHookInterface,
  type ServiceContainerConstructorInterface,
  type ServiceContainerInterface,
  ServiceContainerInterfaceResolver,
} from "#/ilos/common/index.ts";
import { ExtensionRegistry } from "../container/ExtensionRegistry.ts";
import { Container, HookRegistry } from "../container/index.ts";

/**
 * Service container parent class
 *
 * @export
 * @abstract
 * @class ServiceContainer
 * @implements {ServiceContainerInterface}
 */
export abstract class ServiceContainer
  implements ServiceContainerInterface, InitHookInterface, DestroyHookInterface, RegisterHookInterface {
  readonly extensions: NewableType<ExtensionInterface>[] = [];

  protected registerHookRegistry = new HookRegistry<RegisterHookInterface>(
    "register",
    false,
  );
  protected initHookRegistry = new HookRegistry<InitHookInterface>("init");
  protected destroyHookRegistry = new HookRegistry<DestroyHookInterface>(
    "destroy",
  );
  protected extensionRegistry: ExtensionRegistry | null = null;

  protected readonly container: ContainerInterface;
  protected readonly parent?: ServiceContainerInterface;

  constructor(container?: ContainerInterface) {
    this.container = container ? container.createChild() : new Container();
    this.registerSelf();
  }

  protected registerSelf() {
    this.container.bind(ServiceContainerInterfaceResolver).toConstantValue(
      this,
    );
    this.extensionRegistry = new ExtensionRegistry(this);

    if (!this.extensionRegistry) {
      throw new Error("Extension registry is not set");
    }
    this.extensionRegistry.importFromParent();
  }

  /**
   * Register hook add children and extension, then dispatch register
   * @memberof ServiceContainer
   */
  async register() {
    if (!this.extensionRegistry) {
      throw new Error("Extension registry is not set");
    }

    for (const extension of this.extensions) {
      this.extensionRegistry.register(extension);
    }

    this.extensionRegistry.apply();

    this.registerChildren();
    await this.registerHookRegistry.dispatch(this);
  }

  async init() {
    await this.initHookRegistry.dispatch(this);
  }

  async destroy() {
    await this.destroyHookRegistry.dispatch(this);
  }

  /**
   * Return the container
   * @returns {ContainerInterface}
   * @memberof ServiceProvider
   */
  public getContainer(): ContainerInterface {
    return this.container;
  }

  public registerHooks(hooker: object, identifier?: IdentifierType): void {
    this.registerHookRegistry.register(hooker, identifier);
    this.initHookRegistry.register(hooker, identifier);
    this.destroyHookRegistry.register(hooker, identifier);
  }

  protected registerChildren() {
    const children = readIlos<ServiceContainerConstructorInterface<ServiceContainerInterface>[]>(
      this.constructor,
      "children",
    );
    if (children) {
      for (const child of children) {
        const childInstance = new child(this.getContainer());
        this.getContainer().bind(child).toConstantValue(childInstance);
        this.getContainer().bind(childrenSymbol).toConstantValue(childInstance);
        this.registerHooks(childInstance);
      }
    }
  }

  public get<T>(identifier: IdentifierType<T>): T {
    return this.container.get<T>(identifier);
  }

  public bind(ctor: NewableType<unknown>, identifier?: IdentifierType) {
    this.container.bind(ctor).toSelf();
    if (identifier) {
      this.container.bind(identifier).toService(ctor);
      return;
    }

    const taggedIdentifier = readIlos(ctor, "identifier") as
      | IdentifierType
      | IdentifierType[];
    if (taggedIdentifier) {
      if (!Array.isArray(taggedIdentifier)) {
        this.container.bind(taggedIdentifier).toService(ctor);
      } else {
        for (const id of taggedIdentifier) {
          this.container.bind(id).toService(ctor);
        }
      }
    }
  }

  public ensureIsBound(
    identifier: IdentifierType,
    fallback?: NewableType<unknown>,
    fallbackIdentifier?: IdentifierType,
  ) {
    if (this.container.isBound(identifier)) {
      return;
    }

    if (fallback) {
      this.bind(fallback, fallbackIdentifier);
      return;
    }

    const name = typeof identifier === "string"
      ? identifier
      : typeof identifier === "function"
      ? identifier.name
      : identifier.toString();
    throw new Error(`Unable to find bindings for ${name}`);
  }

  public overrideBinding(identifier: IdentifierType, ctor: NewableType<unknown>) {
    if (this.container.isBound(identifier)) {
      this.container.unbind(identifier);
    }

    this.bind(ctor, identifier);
  }
}
