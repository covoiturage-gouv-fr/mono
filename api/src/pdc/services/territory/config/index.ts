import * as connections from "@/config/connections.ts";
import * as ajv from "./ajv.ts";
import * as filterOutput from "./filterOutput.ts";

export const config = {
  ajv,
  // SessionRepository (purge des sessions Redis à la suppression d'un territoire) : il lui faut connections.redis.
  connections,
  filterOutput,
};
