import type { Cursor } from "#/ilos/connection-postgres/index.ts";
import type { UnboundedSlices } from "../../policy/contracts/common/interfaces/Slices.ts";
import type { PolicyStatsInterface } from "../contracts/interfaces/PolicySliceStatInterface.ts";
import type { APDFTripInterface } from "./APDFTripInterface.ts";

export interface TzResultInterface {
  name: string;
  utc_offset: string;
}

export interface CampaignSearchParamsInterface {
  campaign_id: number;
  operator_id: number;
  start_date: Date;
  end_date: Date;
  // SIREN (9 chiffres) du territoire financeur, quand la campagne expose le delta
  // déclaré vs calculé (config extras.declared_incentives). Absent sinon.
  declared_siren?: string | null;
}

export interface DataRepositoryInterface {
  getPolicyActiveOperators(
    campaign_id: number,
    start_date: Date,
    end_date: Date,
  ): Promise<number[]>;
  getPolicyStats(
    params: CampaignSearchParamsInterface,
    slices: UnboundedSlices | [],
  ): Promise<PolicyStatsInterface>;
  getPolicyCursor(
    params: CampaignSearchParamsInterface,
  ): Promise<Cursor<APDFTripInterface>>;
}

export abstract class DataRepositoryProviderInterfaceResolver implements DataRepositoryInterface {
  public async getPolicyActiveOperators(
    _campaign_id: number,
    _start_date: Date,
    _end_date: Date,
  ): Promise<number[]> {
    throw new Error("Not implemented");
  }

  public async getPolicyStats(
    _params: CampaignSearchParamsInterface,
    _slices: UnboundedSlices | [],
  ): Promise<PolicyStatsInterface> {
    throw new Error("Not implemented");
  }

  public async getPolicyCursor(
    _params: CampaignSearchParamsInterface,
  ): Promise<Cursor<APDFTripInterface>> {
    throw new Error("Not implemented");
  }
}
