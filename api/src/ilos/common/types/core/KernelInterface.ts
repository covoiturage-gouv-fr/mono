import type { ContextType, ParamsType, ResultType, RPCSingleCallType, RPCSingleResponseType } from "../call/index.ts";
import { type ServiceContainerInterface, ServiceContainerInterfaceResolver } from "./ServiceContainerInterface.ts";
import type { BootstrapHookInterface } from "../hooks/BootstrapHookInterface.ts";
import type { ShutdownHookInterface } from "../hooks/ShutdownHookInterface.ts";

export interface KernelInterface extends ServiceContainerInterface, BootstrapHookInterface, ShutdownHookInterface {
  /**
   * Handle a single RPC call and provide an RPC response
   * @param {RPCSingleCallType} call
   * @returns {(Promise<RPCSingleResponseType | void>)}
   * @memberof KernelInterface
   */
  handle(call: RPCSingleCallType): Promise<RPCSingleResponseType | void>;

  call<P = ParamsType, R = ResultType>(
    method: string,
    params: P,
    context: ContextType,
  ): Promise<R>;

  notify<P = ParamsType>(
    method: string,
    params: P,
    context: ContextType,
  ): Promise<void>;
}

export abstract class KernelInterfaceResolver extends ServiceContainerInterfaceResolver implements KernelInterface {
  async handle(_call: RPCSingleCallType): Promise<RPCSingleResponseType | void> {
    throw new Error();
  }

  async call<P = ParamsType, R = ResultType>(
    _method: string,
    _params: P,
    _context: ContextType,
  ): Promise<R> {
    throw new Error();
  }

  async notify<P = ParamsType>(
    _method: string,
    _params: P,
    _context: ContextType,
  ): Promise<void> {
    throw new Error();
  }

  async bootstrap() {
    throw new Error();
  }

  async shutdown() {
    throw new Error();
  }
}
