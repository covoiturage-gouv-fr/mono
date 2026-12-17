import type { KeywordDefinition } from "#/pdc/providers/validator/index.ts";
import type { ValidateFunction } from "ajv";

import { dateCast } from "./cast/dateCast.ts";
import { phoneCast } from "./cast/phoneCast.ts";
import { phonetruncCast } from "./cast/phonetruncCast.ts";

const castStore = {
  date: dateCast(),
  isodate: dateCast(true),
  phone: phoneCast,
  phonetrunc: phonetruncCast,
};

export const castKeyword: KeywordDefinition = {
  keyword: "cast",
  type: "string",
  modifying: true,
  errors: false,
  compile: (castKeyword: string) => (data: string, dataCtx: Parameters<ValidateFunction>[1]): boolean => {
    if (castKeyword in castStore) {
      try {
        /**
         * The access to the parent data object and the current property name allow to create keywords
         * that modify the validated data.
         * (modifying option MUST be used in keyword definition in this case).
         */
        (dataCtx!.parentData as Record<string | number, unknown>)[dataCtx!.parentDataProperty] = castStore
          [castKeyword as keyof typeof castStore](
            data,
          );
      } catch {
        return false;
      }
    }
    return true;
  },
  metaSchema: {
    type: "string",
    enum: Reflect.ownKeys(castStore),
  },
};
