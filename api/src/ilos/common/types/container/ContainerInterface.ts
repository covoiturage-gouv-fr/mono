import type { ContextType, ParamsType, ResultType } from "../call/index.ts";
import type { FunctionalHandlerInterface, HandlerConfigType, HandlerInterface } from "../handler/index.ts";
import type { NewableType } from "../shared/index.ts";
import type { IdentifierType } from "./IdentifierType.ts";

export type FactoryContext = { container: ContainerInterface };

export interface BindingToSyntax<T> {
  toSelf(): void;
  to(ctor: NewableType<T>): void;
  toConstantValue(value: T): void;
  toService(identifier: IdentifierType<T>): void;
  toFactory(factory: (context: FactoryContext) => unknown): void;
}

export interface ContainerInterface {
  parent: ContainerInterface | null;
  root: ContainerInterface;
  bind<T>(identifier: IdentifierType<T>): BindingToSyntax<T>;
  rebind<T>(identifier: IdentifierType<T>): BindingToSyntax<T>;
  unbind(identifier: IdentifierType): void;
  isBound(identifier: IdentifierType): boolean;
  get<T>(identifier: IdentifierType<T>): T;
  getAll<T>(identifier: IdentifierType<T>): T[];
  getAllAsync<T>(identifier: IdentifierType<T>): Promise<T[]>;
  resolve<T>(ctor: NewableType<T>): T;
  createChild(): ContainerInterface;
  setHandler(handler: NewableType<HandlerInterface>): void;
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  getHandler<P = ParamsType, C = ContextType, R = ResultType>(
    config: HandlerConfigType,
  ): FunctionalHandlerInterface;
  getHandlers(): (HandlerConfigType & { resolver: FunctionalHandlerInterface })[];
}
