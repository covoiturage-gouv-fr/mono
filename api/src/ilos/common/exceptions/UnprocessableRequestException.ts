import { Exception } from "./Exception.ts";

export class UnprocessableRequestException extends Exception {
  constructor(data?: unknown, problem?: Exception["problem"]) {
    super("Unprocessable Request");
    this.nolog = true;
    this.problem = problem;
    this.rpcError = {
      data,
      code: -32422,
      message: this.message,
    };
    this.httpCode = 422;
  }
}
