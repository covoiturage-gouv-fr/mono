import { macroWithPattern, noNulOrSurrogate } from "./common/schemas/createJourneyCommon.ts";
import { operatorJourneyIdSchemaV3_5 } from "./common/schemas/createJourneySchemaV3_5.ts";

export const alias = "journey.cancel";
export const v3_5alias = "journey.cancel.v3_5";
export const cancel = {
  $id: alias,
  anyOf: [
    {
      type: "object",
      required: ["operator_journey_id", "code"],
      additionalProperties: false,
      properties: {
        operator_journey_id: macroWithPattern("varchar", noNulOrSurrogate),
        code: {
          type: "string",
          pattern: "^[0-9A-Za-z_-]{0,32}$",
          maxLength: 32,
        },
        message: {
          type: "string",
          maxLength: 512,
        },
      },
    },
  ],
};

export const cancelV3_5 = {
  anyOf: [{
    ...cancel.anyOf[0],
    properties: { ...cancel.anyOf[0].properties, operator_journey_id: operatorJourneyIdSchemaV3_5 },
  }],
};

export const binding = [alias, cancel];
export const bindingV3_5 = [v3_5alias, cancelV3_5];
