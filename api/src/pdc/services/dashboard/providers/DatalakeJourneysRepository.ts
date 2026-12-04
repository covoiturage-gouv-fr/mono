import { provider } from "@/ilos/common/index.ts";
import { DenoPostgresConnection } from "@/ilos/connection-postgres/index.ts";
import sql from "@/lib/pg/sql.ts";
import {
  CallerScope,
  JourneysIncentiveByDayParamsInterface,
  JourneysIncentiveByDayResultInterface,
  JourneysIncentiveByMonthParamsInterface,
  JourneysIncentiveByMonthResultInterface,
  JourneysOperatorsByDayParamsInterface,
  JourneysOperatorsByDayResultInterface,
  JourneysOperatorsByMonthParamsInterface,
  JourneysOperatorsByMonthResultInterface,
  JourneysRepositoryInterface,
  JourneysRepositoryInterfaceResolver,
} from "../interfaces/JourneysRepositoryInterface.ts";
import { DatalakeClient } from "./DatalakeClient.ts";
import { assertCampaignInScope, callerOperatorId, dayWindow } from "./JourneysScope.ts";

type Counters = { journeys: number; incented_journeys: number; incentive_amount: number };

const sumCounters = (acc: Counters, row: Counters): Counters => ({
  journeys: acc.journeys + row.journeys,
  incented_journeys: acc.incented_journeys + row.incented_journeys,
  incentive_amount: acc.incentive_amount + row.incentive_amount,
});

// Somme les lignes par clé (somme des opérateurs), dans l'ordre d'apparition.
function groupSum<R extends Counters, K>(rows: R[], key: (r: R) => string, head: (r: R) => K): (K & Counters)[] {
  const groups = new Map<string, K & Counters>();
  for (const row of rows) {
    const k = key(row);
    const prev = groups.get(k) ?? { ...head(row), journeys: 0, incented_journeys: 0, incentive_amount: 0 };
    groups.set(k, { ...prev, ...sumCounters(prev, row) });
  }
  return [...groups.values()];
}

@provider({
  identifier: JourneysRepositoryInterfaceResolver,
})
export class DatalakeJourneysRepository implements JourneysRepositoryInterface {
  constructor(private pgConnection: DenoPostgresConnection, private datalake: DatalakeClient) {}

  async getIncentiveByDay(
    params: JourneysIncentiveByDayParamsInterface & CallerScope,
  ): Promise<JourneysIncentiveByDayResultInterface[]> {
    const rows = await this.fetchByDay(params);
    return groupSum(rows, (r) => r.start_date, (r) => ({
      start_date: r.start_date,
      campaign_id: params.campaign_id,
    })) as unknown as JourneysIncentiveByDayResultInterface[];
  }

  async getIncentiveByMonth(
    params: JourneysIncentiveByMonthParamsInterface & CallerScope,
  ): Promise<JourneysIncentiveByMonthResultInterface[]> {
    const rows = await this.fetchByMonth(params);
    return groupSum(rows, (r) => `${r.year}-${r.month}`, (r) => ({
      year: r.year,
      month: r.month,
      campaign_id: params.campaign_id,
    }));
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
    })) as unknown as JourneysOperatorsByDayResultInterface[];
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
    })) as unknown as JourneysOperatorsByMonthResultInterface[];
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
    const rows = await this.pgConnection.query<{ _id: number; name: string }>(sql`
      SELECT _id, name FROM operator.operators WHERE _id = ANY(${unique}::int[])
    `);
    return new Map(rows.map((r) => [r._id, r.name]));
  }
}
