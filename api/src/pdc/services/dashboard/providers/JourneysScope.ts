import { ForbiddenException, NotFoundException } from "@/ilos/common/index.ts";
import { DenoPostgresConnection } from "@/ilos/connection-postgres/index.ts";
import sql from "@/lib/pg/sql.ts";
import { CallerScope } from "../interfaces/JourneysRepositoryInterface.ts";

// Cloisonnement : un territoire ne voit que ses campagnes, un opérateur que ses lignes (voir `callerOperatorId`), un compte RPC n'est pas restreint.
export async function assertCampaignInScope(
  pgConnection: DenoPostgresConnection,
  params: { campaign_id: number } & CallerScope,
): Promise<void> {
  assertCallerHasScope(params);
  if (!params.territory_id) return;

  const rows = await pgConnection.query<{ one: number }>(sql`
    SELECT 1 AS one
    FROM policy.policies
    WHERE _id = ${params.campaign_id} AND territory_id = ${params.territory_id}
    LIMIT 1
  `);
  if (!rows.length) throw new NotFoundException();
}

// Fail-closed : seul un compte registry peut n'avoir ni territoire ni opérateur.
export function assertCallerHasScope(params: CallerScope): void {
  if (params.territory_id || params.operator_id) return;
  if (!params.role?.startsWith("registry.")) throw new ForbiddenException();
}

// Un appelant opérateur ne lit que ses propres chiffres, jamais le détail de ses concurrents.
export function callerOperatorId(params: CallerScope): number | undefined {
  return params.operator_id || undefined;
}

// Fenêtre des routes « par jour » : de la date (ou aujourd'hui) moins 2 mois, à la date.
export function dayWindow(date?: Date): { from: string; to: string } {
  const end = date ? new Date(date) : new Date();
  const to = end.toISOString().split("T")[0];
  end.setUTCMonth(end.getUTCMonth() - 2);
  return { from: end.toISOString().split("T")[0], to };
}
