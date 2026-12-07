import {
  createJourneySchemaV3,
  driverSchema,
  identitySchema as identitySchemaV3,
  passengerSchema,
} from "./createJourneySchemaV3.ts";

const omit = <T extends Record<string, unknown>>(obj: T, keys: string[]) =>
  Object.fromEntries(Object.entries(obj).filter(([k]) => !keys.includes(k)));

const { identity_key, operator_user_id, phone_trunc } = identitySchemaV3.properties;

const identitySchema = {
  ...identitySchemaV3,
  required: ["operator_user_id", "identity_key", "phone_trunc"],
  properties: { identity_key, operator_user_id, phone_trunc },
};

export const createJourneySchemaV3_5 = {
  ...createJourneySchemaV3,
  properties: {
    // operator_id reste : le middleware de groupe l'injecte depuis l'opérateur authentifié.
    ...omit(createJourneySchemaV3.properties, ["licence_plate", "incentive_counterparts"]),
    driver: { ...driverSchema, properties: { ...driverSchema.properties, identity: identitySchema } },
    passenger: {
      ...passengerSchema,
      properties: { ...omit(passengerSchema.properties, ["payments"]), identity: identitySchema },
    },
  },
};
