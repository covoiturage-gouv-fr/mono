import type { ExtensionInterface } from "./ExtensionInterface.ts";
import type { ContainerInterface, IdentifierType } from "../container/index.ts";
import type { NewableType } from "../shared/index.ts";

// export type ServiceContainerConstructorInterface<T = unknown> = new (parent?: ServiceContainerInterface) => T;
export type ServiceContainerConstructorInterface<T = unknown> = new (
  parent?: ContainerInterface,
) => T;

export interface ServiceContainerInterface {
  readonly extensions: NewableType<ExtensionInterface>[];
  registerHooks(hooker: object, identifier?: IdentifierType): void;

  /**
   * Get the container
   * @returns {ContainerInterface}
   * @memberof ServiceProviderInterface
   */
  getContainer(): ContainerInterface;

  get<T>(identifier: IdentifierType<T>): T;
  bind(ctor: NewableType<unknown>, identifier?: IdentifierType): void;
  ensureIsBound(identifier: IdentifierType, fallback?: NewableType<unknown>): void;
  overrideBinding(identifier: IdentifierType, ctor: NewableType<unknown>): void;
}

export abstract class ServiceContainerInterfaceResolver implements ServiceContainerInterface {
  readonly extensions: NewableType<ExtensionInterface>[] = [];

  registerHooks(_hooker: object, __identifier?: IdentifierType): void {
    throw new Error();
  }

  getContainer(): ContainerInterface {
    throw new Error();
  }

  get<T>(_identifier: IdentifierType<T>): T {
    throw new Error();
  }

  bind(_ctor: NewableType<unknown>, _identifier?: IdentifierType): void {
    throw new Error();
  }

  ensureIsBound(_identifier: IdentifierType, _fallback?: NewableType<unknown>): void {
    throw new Error();
  }

  overrideBinding(_identifier: IdentifierType, _ctor: NewableType<unknown>): void {
    throw new Error();
  }
}
