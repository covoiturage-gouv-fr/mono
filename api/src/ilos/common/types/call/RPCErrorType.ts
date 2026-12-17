export type RPCErrorType = {
  code: number;
  message: string;
  // deno-lint-ignore no-explicit-any -- lu tel quel par les appelants (rpcError.data)
  data?: any;
};
