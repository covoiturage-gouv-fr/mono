import { macroWithPattern, noNulOrSurrogate } from './common/schemas/createJourneyCommon.ts';
import { operatorJourneyIdSchemaV3_5 } from './common/schemas/createJourneySchemaV3_5.ts';

export const alias = 'journey.status';
export const v3_5alias = 'journey.status.v3_5';
export const status = {
  $id: alias,
  type: 'object',
  required: ['operator_journey_id'],
  additionalProperties: false,
  properties: {
    operator_journey_id: macroWithPattern('varchar', noNulOrSurrogate),
  },
};

const { $id: _id, ...statusWithoutId } = status;
export const statusV3_5 = {
  ...statusWithoutId,
  properties: { operator_journey_id: operatorJourneyIdSchemaV3_5 },
};

export const binding = [alias, status];
export const bindingV3_5 = [v3_5alias, statusV3_5];
