import type { Timezone } from "#/pdc/providers/validator/types.ts";

export type ExcelCampaignConfig = {
  tz: Timezone;
  booster_dates: Set<string>;
  extras: {
    idfm_oise2025?: { start_date: Date; end_date: Date; coms: Iterable<string> };
  } & Record<string | number | symbol, unknown>;
};
