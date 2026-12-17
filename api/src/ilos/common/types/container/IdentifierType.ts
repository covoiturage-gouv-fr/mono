import type { NewableType } from "../shared/NewableType.ts";
import type { AbstractType } from "../shared/AbstractType.ts";

export type IdentifierType<T = any> =
  | string
  | symbol
  | NewableType<T>
  | AbstractType<T>;
