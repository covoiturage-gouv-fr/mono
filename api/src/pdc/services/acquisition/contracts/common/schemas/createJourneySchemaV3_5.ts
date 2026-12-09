import { macroWithPattern, operatorIdPattern } from "./createJourneyCommon.ts";
import {
  createJourneySchemaV3,
  driverSchema,
  identitySchema as identitySchemaV3,
  passengerSchema,
  timeGeoPointSchema,
} from "./createJourneySchemaV3.ts";

const omit = <T extends Record<string, unknown>>(obj: T, keys: string[]) =>
  Object.fromEntries(Object.entries(obj).filter(([k]) => !keys.includes(k)));

export const operatorJourneyIdSchemaV3_5 = {
  type: "string",
  minLength: 1,
  maxLength: 256,
  pattern: operatorIdPattern,
};

// RFC 3339 : séparateur T et décalage avec deux-points.
const rfc3339 = "^\\d{4}-\\d{2}-\\d{2}[Tt]\\d{2}:\\d{2}:\\d{2}(\\.\\d+)?([Zz]|[+-]\\d{2}:\\d{2})$";

export const timeGeoPointSchemaV3_5 = {
  ...timeGeoPointSchema,
  properties: {
    ...timeGeoPointSchema.properties,
    datetime: macroWithPattern("timestamp", rfc3339),
  },
};

const identitySchema = {
  ...identitySchemaV3,
  required: ["operator_user_id", "identity_key", "phone_trunc"],
  properties: {
    identity_key: { type: "string", pattern: "^[a-f0-9]{64}$", minLength: 64, maxLength: 64 },
    operator_user_id: macroWithPattern("varchar", operatorIdPattern),
    phone_trunc: macroWithPattern("phonetrunc", "^\\+[0-9]{8,12}$"),
  },
};

export const createJourneySchemaV3_5 = {
  ...createJourneySchemaV3,
  properties: {
    // operator_id reste : le middleware de groupe l'injecte depuis l'opérateur authentifié.
    ...omit(createJourneySchemaV3.properties, ["licence_plate", "incentive_counterparts"]),
    operator_journey_id: operatorJourneyIdSchemaV3_5,
    operator_trip_id: macroWithPattern("varchar", operatorIdPattern),
    start: timeGeoPointSchemaV3_5,
    end: timeGeoPointSchemaV3_5,
    driver: { ...driverSchema, properties: { ...driverSchema.properties, identity: identitySchema } },
    passenger: {
      ...passengerSchema,
      properties: { ...omit(passengerSchema.properties, ["payments"]), identity: identitySchema },
    },
  },
};
