import { Exception } from "./Exception.ts";

export class ServiceUnavailableException extends Exception {
  constructor(data?: unknown) {
    super("Service Unavailable");
    this.nolog = true;
    this.rpcError = {
      data,
      code: -32503,
      message: this.message,
    };
    this.httpCode = 503;
  }
}
