import { Exception } from "./Exception.ts";

export class ConflictException extends Exception {
  constructor(data?: unknown, problem?: Exception["problem"]) {
    super("Conflict");
    this.nolog = true;
    this.problem = problem;
    this.rpcError = {
      data,
      code: -32509,
      message: this.message,
    };
    this.httpCode = 409;
  }
}
