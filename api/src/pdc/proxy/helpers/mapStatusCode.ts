import type { RPCSingleResponseType } from "#/ilos/common/index.ts";

// https://www.jsonrpc.org/historical/json-rpc-over-http.html#response-codes
export function mapStatusCode(results: RPCSingleResponseType): number {
  // 422 -32700            Parse error.
  // 400 -32600            Invalid Request.
  // 404 -32601            Method not found.
  // 400 -32602            Invalid params.
  // 500 -32603            Internal error.
  // 500 -32099...-32000   Server error.
  const { error } = results || { error: null };
  if (error) {
    switch (error.code) {
      // Bad Request
      case -32600:
      case -32602:
        return 400;

      // Unauthorized
      case -32501:
        return 401;

      // Forbidden
      case -32503:
        return 403;

      // Not Found (ressource)
      case -32504:
        return 404;

      // Method Not found
      case -32601:
        return 405;

      // Conflict
      case -32509:
        return 409;

      // Timeout
      case -32408:
        return 408;

      // Parse error --> Unprocessable entity
      case -32700:
        return 422;

      // Server Error
      default:
        return 500;
    }
  }

  // OK
  return 200;
}
