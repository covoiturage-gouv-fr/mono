import type { KeywordDefinition } from "#/pdc/providers/validator/index.ts";
import type { ValidateFunction } from "ajv";
import filterXSS, { type IFilterXSSOptions } from "xss";

export type SanitizeInterface = boolean | IFilterXSSOptions;

export const sanitizeKeyword: KeywordDefinition = {
  keyword: "sanitize",
  type: "string",
  errors: false,
  modifying: true,
  compile(opt: SanitizeInterface) {
    // strip all to plain-text
    // @source https://jsxss.com/en/examples/no_tag.html
    const options: IFilterXSSOptions = typeof opt === "object" ? { ...opt } : {
      whiteList: {}, // empty, means filter out all tags
      stripIgnoreTag: true, // filter out all HTML not in the whilelist
      stripIgnoreTagBody: ["script"], // the script tag is a special case, we need
    };

    return (data: string, dataCtx: Parameters<ValidateFunction>[1]): boolean => {
      // bypassing is fine
      if (!opt) return true;

      // replace the value by the filtered one
      const ctx = dataCtx!;
      if ("parentData" in ctx && "parentDataProperty" in ctx) {
        (ctx.parentData as Record<string | number, unknown>)[ctx.parentDataProperty] = filterXSS(
          data,
          options,
        );
        return true;
      }

      return false;
    };
  },
  metaSchema: {
    oneOf: [
      { type: "boolean" },
      // simple conversion of IFilterXSSOptions without functions support
      {
        type: "object",
        additionalProperties: false,
        properties: {
          whitelist: { type: "object" },
          stripIgnoreTag: { type: "boolean" },
          stripIgnoreTagBody: {
            oneOf: [{ type: "boolean" }, {
              type: "array",
              items: { type: "string" },
            }],
          },
          allowCommentTag: { type: "boolean" },
          stripBlankChar: { type: "boolean" },
          css: {
            oneOf: [{ type: "boolean" }, {
              type: "object",
              additionalProperties: false,
            }],
          },
        },
      },
    ],
  },
};
