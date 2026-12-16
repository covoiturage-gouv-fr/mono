import type { ParamsType } from "./ParamsType.ts";
import type { ContextType } from "./ContextType.ts";

export type ParamsWithContextType = {
  params?: ParamsType;
  _context: ContextType;
};
