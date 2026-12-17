import { ConfigInterfaceResolver, provider, ServiceUnavailableException } from "#/ilos/common/index.ts";

export type DatalakeByDayRow = {
  start_date: string;
  operator_id: number;
  journeys: number;
  incented_journeys: number;
  incentive_amount: number;
};

export type DatalakeByMonthRow = Omit<DatalakeByDayRow, "start_date"> & { year: number; month: number };

const TIMEOUT_MS = 5000;

export class DatalakeClient {
  static readonly ilos = provider();
  static readonly inject = [ConfigInterfaceResolver] as const;

  private config: ConfigInterfaceResolver;
  private url = "";
  private key = "";

  constructor(config: ConfigInterfaceResolver) {
    this.config = config;
  }

  init(): void {
    this.url = this.config.get("datalake.url", "");
    this.key = this.config.get("datalake.key", "");
  }

  getByDay(
    campaignId: number,
    params: { from: string; to: string; operatorId?: number },
  ): Promise<DatalakeByDayRow[]> {
    const query = new URLSearchParams({ from: params.from, to: params.to });
    if (params.operatorId) query.set("operator_id", String(params.operatorId));
    return this.get(`campaigns/${campaignId}/by-day`, query);
  }

  getByMonth(campaignId: number, params: { year?: number; operatorId?: number }): Promise<DatalakeByMonthRow[]> {
    const query = new URLSearchParams();
    if (params.year) query.set("year", String(params.year));
    if (params.operatorId) query.set("operator_id", String(params.operatorId));
    return this.get(`campaigns/${campaignId}/by-month`, query);
  }

  private async get<T>(path: string, query: URLSearchParams): Promise<T[]> {
    if (!this.url || !this.key) throw new ServiceUnavailableException();
    const qs = query.toString();
    const url = `${this.url.replace(/\/+$/, "")}/internal/v1/partners/${path}${qs ? `?${qs}` : ""}`;
    let res: Response;
    try {
      res = await fetch(url, {
        headers: { Authorization: `Bearer ${this.key}` },
        signal: AbortSignal.timeout(TIMEOUT_MS),
        redirect: "error",
      });
    } catch {
      throw new ServiceUnavailableException();
    }
    // 401/422/5xx : jamais relayés au client, le détail (et la clé) restent côté serveur.
    if (!res.ok) {
      await res.body?.cancel();
      throw new ServiceUnavailableException();
    }
    return await res.json() as T[];
  }
}
