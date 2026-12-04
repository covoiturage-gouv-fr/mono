import { provider } from "@/ilos/common/index.ts";
import { DenoPostgresConnection } from "@/ilos/connection-postgres/index.ts";
import sql, { join, raw } from "@/lib/pg/sql.ts";
import {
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
import { CallerScope } from "../interfaces/JourneysRepositoryInterface.ts";
import { assertCampaignInScope, callerOperatorId, dayWindow } from "./JourneysScope.ts";

@provider({
  identifier: JourneysRepositoryInterfaceResolver,
})
export class JourneysRepository implements JourneysRepositoryInterface {
  private readonly tableByMonth = "dashboard_stats.campaigns_by_month";
  private readonly tableByDay = "dashboard_stats.campaigns_by_day";
  private readonly tableOperators = "operator.operators";

  constructor(private pgConnection: DenoPostgresConnection) {}

  private operatorFilter(params: CallerScope) {
    const operatorId = callerOperatorId(params);
    return operatorId ? [sql`operator_id = ${operatorId}`] : [];
  }

  async getIncentiveByDay(
    params: JourneysIncentiveByDayParamsInterface & CallerScope,
  ): Promise<JourneysIncentiveByDayResultInterface[]> {
    await assertCampaignInScope(this.pgConnection, params);
    const { from, to } = dayWindow(params.date);
    const filters = [
      sql`campaign_id = ${params.campaign_id}`,
      sql`start_date <= ${to}`,
      sql`start_date >= ${from}`,
      ...this.operatorFilter(params),
    ];
    const query = sql`
      SELECT 
        to_char(start_date, 'YYYY-MM-DD') AS start_date,
        campaign_id,
        sum(journeys) as journeys,
        sum(incented_journeys) as incented_journeys,
        sum(incentive_amount) as incentive_amount
      FROM ${raw(this.tableByDay)}
      WHERE ${join(filters, ` AND `)}
      GROUP BY 1,2
      ORDER BY 1
    `;
    const rows = await this.pgConnection.query<JourneysIncentiveByDayResultInterface>(query);
    return rows;
  }

  async getIncentiveByMonth(
    params: JourneysIncentiveByMonthParamsInterface & CallerScope,
  ): Promise<JourneysIncentiveByMonthResultInterface[]> {
    await assertCampaignInScope(this.pgConnection, params);
    const filters = [
      sql`campaign_id = ${params.campaign_id}`,
      ...this.operatorFilter(params),
    ];
    if (params.year) {
      filters.push(sql`year = ${params.year}`);
    }

    const query = sql`
      SELECT 
        year,
        month,
        campaign_id,
        sum(journeys) as journeys,
        sum(incented_journeys) as incented_journeys,
        sum(incentive_amount) as incentive_amount
      FROM ${raw(this.tableByMonth)}
      WHERE ${join(filters, " AND ")}
      GROUP BY 1,2,3
      ORDER BY 1,2
    `;
    const rows = await this.pgConnection.query<JourneysIncentiveByMonthResultInterface>(query);
    return rows;
  }

  async getOperatorsByDay(
    params: JourneysOperatorsByDayParamsInterface & CallerScope,
  ): Promise<JourneysOperatorsByDayResultInterface[]> {
    await assertCampaignInScope(this.pgConnection, params);
    const { from, to } = dayWindow(params.date);
    const filters = [
      sql`campaign_id = ${params.campaign_id}`,
      sql`start_date <= ${to}`,
      sql`start_date >= ${from}`,
      ...this.operatorFilter(params),
    ];

    const query = sql`
      SELECT 
        to_char(a.start_date, 'YYYY-MM-DD') AS start_date,
        a.campaign_id,
        a.operator_id,
        b.name as operator_name,
        a.journeys,
        a.incented_journeys,
        a.incentive_amount
      FROM ${raw(this.tableByDay)} AS a
      LEFT JOIN ${raw(this.tableOperators)} AS b ON b._id = a.operator_id
      WHERE ${join(filters, " AND ")}
      ORDER BY 1,2,3
    `;
    const rows = await this.pgConnection.query<JourneysOperatorsByDayResultInterface>(query);
    return rows;
  }

  async getOperatorsByMonth(
    params: JourneysOperatorsByMonthParamsInterface & CallerScope,
  ): Promise<JourneysOperatorsByMonthResultInterface[]> {
    await assertCampaignInScope(this.pgConnection, params);
    const filters = [
      sql`campaign_id = ${params.campaign_id}`,
      ...this.operatorFilter(params),
    ];
    if (params.year) {
      filters.push(sql`year = ${params.year}`);
    }
    const query = sql`
      SELECT 
        a.year,
        a.month,
        a.campaign_id,
        a.operator_id,
        b.name as operator_name,
        a.journeys,
        a.incented_journeys,
        a.incentive_amount
      FROM ${raw(this.tableByMonth)} AS a
      LEFT JOIN ${raw(this.tableOperators)} AS b ON b._id = a.operator_id
      WHERE ${join(filters, " AND ")}
      ORDER BY 1,2,3,4
    `;
    const rows = await this.pgConnection.query<JourneysOperatorsByMonthResultInterface>(query);
    return rows;
  }
}
