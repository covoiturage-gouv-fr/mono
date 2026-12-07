import {
  distanceSchema,
  incentivesSchema,
  macroWithPattern,
  noNulOrSurrogate,
  operatorIdPattern,
} from "./common/schemas/createJourneyCommon.ts";
import { operatorJourneyIdSchemaV3_5, timeGeoPointSchemaV3_5 } from "./common/schemas/createJourneySchemaV3_5.ts";
import { timeGeoPointSchema } from "./common/schemas/createJourneySchemaV3.ts";

export const alias = "journey.patch";
export const v3_5alias = "journey.patch.v3_5";
export const schema = {
  type: "object",
  required: ["operator_journey_id", "incentives", "operator_class", "start", "end", "distance"],
  additionalProperties: false,
  properties: {
    operator_id: { macro: "serial" },
    operator_journey_id: macroWithPattern("varchar", noNulOrSurrogate),
    operator_trip_id: macroWithPattern("varchar", noNulOrSurrogate),
    operator_class: { enum: ["A", "B", "C"] },
    start: timeGeoPointSchema,
    end: timeGeoPointSchema,
    distance: distanceSchema,
    incentives: incentivesSchema,
  },
};

// operator_id n'est pas injecté pour le PATCH : il n'a pas sa place dans le corps.
const { operator_id: _operatorId, ...v3_5properties } = schema.properties;
export const schemaV3_5 = {
  ...schema,
  properties: {
    ...v3_5properties,
    operator_journey_id: operatorJourneyIdSchemaV3_5,
    operator_trip_id: macroWithPattern("varchar", operatorIdPattern),
    start: timeGeoPointSchemaV3_5,
    end: timeGeoPointSchemaV3_5,
  },
};

export const binding = [alias, schema];
export const bindingV3_5 = [v3_5alias, schemaV3_5];
