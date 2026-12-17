import { provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql from "#/lib/pg/sql.ts";
import {
  type CallerScope,
  type JourneysIncentiveByDayParamsInterface,
  type JourneysIncentiveByDayResultInterface,
  type JourneysIncentiveByMonthParamsInterface,
  type JourneysIncentiveByMonthResultInterface,
  type JourneysOperatorsByDayParamsInterface,
  type JourneysOperatorsByDayResultInterface,
  type JourneysOperatorsByMonthParamsInterface,
  type JourneysOperatorsByMonthResultInterface,
  type JourneysRepositoryInterface,
  JourneysRepositoryInterfaceResolver,
} from "../interfaces/JourneysRepositoryInterface.ts";
import { DatalakeClient } from "./DatalakeClient.ts";
import { assertCampaignInScope, callerOperatorId, dayWindow } from "./JourneysScope.ts";

export class DatalakeJourneysRepository implements JourneysRepositoryInterface {
  static readonly ilos = provider({
    identifier: JourneysRepositoryInterfaceResolver,
  });
  static readonly inject = [PostgresConnection, DatalakeClient] as const;

  private pgConnection: PostgresConnection;
  private datalake: DatalakeClient;
  constructor(pgConnection: PostgresConnection, datalake: DatalakeClient) {
    this.pgConnection = pgConnection;
    this.datalake = datalake;
  }

  async getIncentiveByDay(
    params: JourneysIncentiveByDayParamsInterface & CallerScope,
  ): Promise<JourneysIncentiveByDayResultInterface[]> {
    const rows = await this.fetchByDay(params);
    const byDay = new Map<string, JourneysIncentiveByDayResultInterface>();
    for (const r of rows) {
      const total = byDay.get(r.start_date) ??
        {
          start_date: r.start_date,
          campaign_id: params.campaign_id,
          journeys: 0,
          incented_journeys: 0,
          incentive_amount: 0,
        };
      total.journeys += r.journeys;
      total.incented_journeys += r.incented_journeys;
      total.incentive_amount += r.incentive_amount;
      byDay.set(r.start_date, total);
    }
    return [...byDay.values()];
  }

  async getIncentiveByMonth(
    params: JourneysIncentiveByMonthParamsInterface & CallerScope,
  ): Promise<JourneysIncentiveByMonthResultInterface[]> {
    const rows = await this.fetchByMonth(params);
    const byMonth = new Map<string, JourneysIncentiveByMonthResultInterface>();
    for (const r of rows) {
      const k = `${r.year}-${r.month}`;
      const total = byMonth.get(k) ??
        {
          year: r.year,
          month: r.month,
          campaign_id: params.campaign_id,
          journeys: 0,
          incented_journeys: 0,
          incentive_amount: 0,
        };
      total.journeys += r.journeys;
      total.incented_journeys += r.incented_journeys;
      total.incentive_amount += r.incentive_amount;
      byMonth.set(k, total);
    }
    return [...byMonth.values()];
  }

  async getOperatorsByDay(
    params: JourneysOperatorsByDayParamsInterface & CallerScope,
  ): Promise<JourneysOperatorsByDayResultInterface[]> {
    const rows = await this.fetchByDay(params);
    const names = await this.operatorNames(rows.map((r) => r.operator_id));
    return rows.map((r) => ({
      start_date: r.start_date,
      campaign_id: params.campaign_id,
      operator_id: r.operator_id,
      operator_name: names.get(r.operator_id) ?? null,
      journeys: r.journeys,
      incented_journeys: r.incented_journeys,
      incentive_amount: r.incentive_amount,
    }));
  }

  async getOperatorsByMonth(
    params: JourneysOperatorsByMonthParamsInterface & CallerScope,
  ): Promise<JourneysOperatorsByMonthResultInterface[]> {
    const rows = await this.fetchByMonth(params);
    const names = await this.operatorNames(rows.map((r) => r.operator_id));
    return rows.map((r) => ({
      year: r.year,
      month: r.month,
      campaign_id: params.campaign_id,
      operator_id: r.operator_id,
      operator_name: names.get(r.operator_id) ?? null,
      journeys: r.journeys,
      incented_journeys: r.incented_journeys,
      incentive_amount: r.incentive_amount,
    }));
  }

  private async fetchByDay(params: JourneysIncentiveByDayParamsInterface & CallerScope) {
    await assertCampaignInScope(this.pgConnection, params);
    const rows = await this.datalake.getByDay(params.campaign_id, {
      ...dayWindow(params.date),
      operatorId: callerOperatorId(params),
    });
    return rows.toSorted((a, b) => a.start_date.localeCompare(b.start_date) || a.operator_id - b.operator_id);
  }

  private async fetchByMonth(params: JourneysIncentiveByMonthParamsInterface & CallerScope) {
    await assertCampaignInScope(this.pgConnection, params);
    const rows = await this.datalake.getByMonth(params.campaign_id, {
      year: params.year,
      operatorId: callerOperatorId(params),
    });
    return rows.toSorted((a, b) => a.year - b.year || a.month - b.month || a.operator_id - b.operator_id);
  }

  private async operatorNames(ids: number[]): Promise<Map<number, string>> {
    const unique = [...new Set(ids)];
    if (!unique.length) return new Map();
    const { rows } = await this.pgConnection.getClient().query<{ _id: number; name: string }>(sql`
      SELECT _id, name FROM operator.operators WHERE _id = ANY(${unique}::int[])
    `);
    return new Map(rows.map((r) => [r._id, r.name]));
  }
}
