import { createJourneySchemaV3 } from "./common/schemas/createJourneySchemaV3.ts";
import { createJourneySchemaV3_5 } from "./common/schemas/createJourneySchemaV3_5.ts";

export const v3alias = "journey.create.v3";
export const v3_5alias = "journey.create.v3_5";

export const v3binding = [v3alias, createJourneySchemaV3];
export const v3_5binding = [v3_5alias, createJourneySchemaV3_5];
