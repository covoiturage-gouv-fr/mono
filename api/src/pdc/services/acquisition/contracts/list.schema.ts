export const alias = "journey.list";
export const v3_5alias = "journey.list.v3_5";
export const list = {
  $id: alias,
  type: "object",
  required: ["status"],
  additionalProperties: false,
  properties: {
    status: {
      type: "string",
      enum: [
        "acquisition_error",
        "validation_error",
        "normalization_error",
        "fraud_error",
        "anomaly_error",
        "ok",
        "expired",
        "canceled",
        "pending",
      ],
    },
    limit: {
      type: "integer",
      minimum: 0,
      // Avant la v3.5, une valeur au-delà de 100 est écrêtée par l'action, sans erreur.
    },
    offset: {
      type: "integer",
      minimum: 0,
      maximum: 10000,
    },
    start: {
      macro: "timestamp",
    },
    end: {
      macro: "timestamp",
    },
  },
};

const { $id: _id, ...listWithoutId } = list;
export const listV3_5 = {
  ...listWithoutId,
  properties: { ...list.properties, limit: { ...list.properties.limit, maximum: 100 } },
};

export const binding = [alias, list];
export const bindingV3_5 = [v3_5alias, listV3_5];
