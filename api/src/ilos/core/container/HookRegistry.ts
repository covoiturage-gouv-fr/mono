import type { HookInterface, IdentifierType, ServiceContainerInterface } from "#/ilos/common/index.ts";
import { hasInterface } from "../helpers/types/hasInterface.ts";

type HookFn = (container: ServiceContainerInterface) => Promise<void> | void;

export class HookRegistry<T> {
  protected method: string;
  protected authorizeIdentifierLookup: boolean;
  protected registry: Set<HookInterface> = new Set();
  protected dispatched = false;

  constructor(
    method: string,
    authorizeIdentifierLookup = true,
  ) {
    this.method = method;
    this.authorizeIdentifierLookup = authorizeIdentifierLookup;
    //
  }

  public register(hooker: object, identifier?: IdentifierType): void {
    const hasIface = hasInterface<T>(hooker, this.method);

    if (hasIface && this.authorizeIdentifierLookup && identifier) {
      return this.add(
        async (container?: ServiceContainerInterface) => {
          if (!container) {
            throw new Error("Container is not set");
          }

          const hooker = container.getContainer().get<T>(identifier as IdentifierType<T>) as Record<string, HookFn>;
          return hooker[this.method](container);
        },
      );
    }

    if (hasIface && (!identifier || this.authorizeIdentifierLookup)) {
      return this.add(
        async (container?: ServiceContainerInterface) => {
          if (!container) {
            throw new Error("Container is not set");
          }

          return (hooker as Record<string, HookFn>)[this.method](container);
        },
      );
    }
  }

  protected add(hook: HookInterface): void {
    if (!this.dispatched) {
      this.registry.add(hook);
    }
  }

  public async dispatch(
    serviceContainer: ServiceContainerInterface,
  ): Promise<void> {
    this.dispatched = true;
    const promises: Promise<void>[] = [];

    for (const [hook] of this.registry.entries()) {
      promises.push((async () => hook(serviceContainer))());
    }
    await Promise.all(promises);
    this.registry.clear();
  }
}
