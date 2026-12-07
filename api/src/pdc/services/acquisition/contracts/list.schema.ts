export const alias = 'journey.list';
export const list = {
  $id: alias,
  type: 'object',
  required: ['status'],
  additionalProperties: false,
  properties: {
    status: {
      type: 'string',
      enum: [
        'acquisition_error',
        'validation_error',
        'normalization_error',
        'fraud_error',
        'anomaly_error',
        'ok',
        'expired',
        'canceled',
        'pending',
      ],
    },
    limit: {
      type: 'integer',
      minimum: 0,
      // « max » n'est pas un mot-clé AJV : le plafond n'a jamais été appliqué, on ne le durcit pas.
      max: 100,
    },
    offset: {
      type: 'integer',
      minimum: 0,
    },
    start: {
      macro: 'timestamp',
    },
    end: {
      macro: 'timestamp',
    },
  },
};

export const binding = [alias, list];
