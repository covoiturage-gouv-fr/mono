import { DestroyHookInterface, InitHookInterface, RegisterHookInterface } from "../hooks/index.ts";
import { NewableType } from "../shared/index.ts";

export type ExtensionInterface =
  | InitHookInterface
  | DestroyHookInterface
  | RegisterHookInterface;

export type ExtensionConfigurationType = {
  name: string;
  key?: symbol;
  autoload?: boolean;
  require?: NewableType<ExtensionInterface>[];
  override?: boolean;
};
