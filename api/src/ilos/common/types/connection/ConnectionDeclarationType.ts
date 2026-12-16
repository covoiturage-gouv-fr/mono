import type { NewableType } from "../shared/index.ts";
import type { ConnectionInterface } from "./ConnectionInterface.ts";

export type ConnectionDeclarationType =
  | {
    use: NewableType<ConnectionInterface>;
    withConfig: string;
    inside?: NewableType<any>[];
  }
  | [NewableType<ConnectionInterface>, string, NewableType<any>[]?];
