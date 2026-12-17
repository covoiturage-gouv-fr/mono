import {
  type BindingToSyntax,
  type ContainerInterface,
  type ContextType,
  type FactoryContext,
  type FunctionalHandlerInterface,
  type HandlerConfigType,
  type HandlerInterface,
  hasPostConstruct,
  type IdentifierType,
  injectTokens,
  MethodNotFoundException,
  type NewableType,
  type ParamsType,
  type ResultType,
} from "#/ilos/common/index.ts";
import { HandlerRegistry } from "./HandlerRegistry.ts";

type Binding = {
  resolve?: (context: Container) => unknown;
  cached: boolean;
  cache?: unknown;
  // Aliases are never cached: resolved on every call from the requesting container, as inversify does.
  transient?: boolean;
};

const nameOf = (identifier: IdentifierType): string =>
  typeof identifier === "function" ? identifier.name : String(identifier);

// Singleton-only container keeping the inversify 6 semantics used by ILOS:
// lookup walks up to the nearest container declaring the identifier, dependencies
// are resolved (and unknown classes auto-bound) from the requesting container.
export class Container implements ContainerInterface {
  protected handlersRegistry: HandlerRegistry = new HandlerRegistry(this);
  protected bindings = new Map<IdentifierType, Binding[]>();
  protected resolving = new Set<IdentifierType>();
  parent: Container | null = null;

  get root(): Container {
    if (this.parent) {
      return this.parent.root;
    }
    return this;
  }

  createChild(): Container {
    const container = new Container();
    container.parent = this;
    return container;
  }

  bind<T>(identifier: IdentifierType<T>): BindingToSyntax<T> {
    const binding: Binding = { cached: false };
    const list = this.bindings.get(identifier) ?? [];
    list.push(binding);
    this.bindings.set(identifier, list);
    const instantiate = (ctor: NewableType<T>) => (context: Container) => context.instantiate(ctor);
    return {
      toSelf: () => {
        if (typeof identifier !== "function") {
          throw new Error(`Cannot bind ${nameOf(identifier)} to itself: not a class`);
        }
        binding.resolve = instantiate(identifier as NewableType<T>);
      },
      to: (ctor) => {
        binding.resolve = instantiate(ctor);
      },
      toConstantValue: (value) => {
        binding.cached = true;
        binding.cache = value;
      },
      toService: (service) => {
        binding.transient = true;
        binding.resolve = (context) => context.get(service);
      },
      toFactory: (factory) => {
        binding.resolve = (context) => factory({ container: context } as FactoryContext);
      },
    };
  }

  rebind<T>(identifier: IdentifierType<T>): BindingToSyntax<T> {
    this.unbind(identifier);
    return this.bind(identifier);
  }

  unbind(identifier: IdentifierType): void {
    if (!this.bindings.delete(identifier)) {
      throw new Error(`Could not unbind serviceIdentifier: ${nameOf(identifier)}`);
    }
  }

  isBound(identifier: IdentifierType): boolean {
    return this.bindings.has(identifier) || !!this.parent?.isBound(identifier);
  }

  get<T>(identifier: IdentifierType<T>): T {
    const bindings = this.lookup(identifier);
    if (bindings.length > 1) {
      throw new Error(`Ambiguous match found for serviceIdentifier: ${nameOf(identifier)}`);
    }
    return this.resolveBinding(bindings[0], identifier) as T;
  }

  getAll<T>(identifier: IdentifierType<T>): T[] {
    return this.lookup(identifier).map((binding) => this.resolveBinding(binding, identifier) as T);
  }

  async getAllAsync<T>(identifier: IdentifierType<T>): Promise<T[]> {
    return this.getAll(identifier);
  }

  resolve<T>(ctor: NewableType<T>): T {
    const isBound = this.isBound(ctor);
    if (!isBound) {
      this.bind(ctor).toSelf();
    }
    const resolved = this.get(ctor);
    if (!isBound) {
      this.unbind(ctor);
    }
    return resolved;
  }

  setHandler(handler: NewableType<HandlerInterface>) {
    return this.handlersRegistry.set(handler);
  }

  getHandler<P = ParamsType, C = ContextType, R = ResultType>(
    config: HandlerConfigType,
  ): FunctionalHandlerInterface<P, C, R> {
    const handler = this.handlersRegistry.get<P, C, R>(config);

    if (!handler) {
      throw new MethodNotFoundException(
        `Handler not found for ${config.signature}`,
      );
    }

    return handler;
  }

  getHandlers(): (HandlerConfigType & { resolver: FunctionalHandlerInterface })[] {
    return this.handlersRegistry.all();
  }

  protected findBindings(identifier: IdentifierType): Binding[] {
    return this.bindings.get(identifier) ?? this.parent?.findBindings(identifier) ?? [];
  }

  protected lookup(identifier: IdentifierType): Binding[] {
    let bindings = this.findBindings(identifier);
    if (bindings.length === 0 && typeof identifier === "function") {
      this.bind(identifier).toSelf();
      bindings = this.findBindings(identifier);
    }
    if (bindings.length === 0) {
      throw new Error(`No matching bindings found for serviceIdentifier: ${nameOf(identifier)}`);
    }
    return bindings;
  }

  protected resolveBinding(binding: Binding, identifier: IdentifierType): unknown {
    if (binding.cached) {
      return binding.cache;
    }
    if (!binding.resolve) {
      throw new Error(`Invalid binding type: ${nameOf(identifier)}`);
    }
    if (this.resolving.has(identifier)) {
      throw new Error(`Circular dependency found: ${nameOf(identifier)}`);
    }
    this.resolving.add(identifier);
    try {
      const value = binding.resolve(this);
      if (!binding.transient) {
        binding.cache = value;
        binding.cached = true;
      }
      return value;
    } finally {
      this.resolving.delete(identifier);
    }
  }

  protected instantiate<T>(ctor: NewableType<T>): T {
    if (injectTokens(ctor).length < ctor.length) {
      throw new Error(
        `${ctor.name}: static inject lists ${injectTokens(ctor).length} token(s), constructor expects ${ctor.length}`,
      );
    }
    const instance = new ctor(...injectTokens(ctor).map((token) => this.get(token)));
    const { boot } = instance as { boot?: () => unknown };
    if (hasPostConstruct(ctor) && typeof boot === "function") {
      let result: unknown;
      try {
        result = boot.call(instance);
      } catch (e) {
        throw new Error(`@postConstruct error in class ${ctor.name}: ${(e as Error).message}`, { cause: e });
      }
      if (result instanceof Promise) {
        throw new Error(`${ctor.name} boot() must be synchronous`);
      }
    }
    return instance;
  }
}
