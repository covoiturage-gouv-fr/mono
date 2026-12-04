import { NotFoundException } from "@/ilos/common/index.ts";
import { DenoPostgresConnection } from "@/ilos/connection-postgres/index.ts";
import sql from "@/lib/pg/sql.ts";
import { CallerScope } from "../interfaces/JourneysRepositoryInterface.ts";

/**
 * Cloisonne une statistique de campagne au périmètre de l'appelant.
 *
 * `campaign_id` vient du corps et la seule garde était `common.observatory.stats`, détenue par
 * tout compte : n'importe qui lisait les montants d'incitation, opérateur par opérateur, de la
 * campagne d'un autre territoire. Un territoire ne voit que ses campagnes ; un opérateur ne
 * voit que ses propres lignes (voir `callerOperatorId`) ; un compte RPC n'est pas restreint.
 */
export async function assertCampaignInScope(
  pgConnection: DenoPostgresConnection,
  params: { campaign_id: number } & CallerScope,
): Promise<void> {
  if (!params.territory_id) return;

  const rows = await pgConnection.query<{ one: number }>(sql`
    SELECT 1 AS one
    FROM policy.policies
    WHERE _id = ${params.campaign_id} AND territory_id = ${params.territory_id}
    LIMIT 1
  `);
  if (!rows.length) throw new NotFoundException();
}

// Un appelant opérateur ne lit que ses propres chiffres, jamais le détail de ses concurrents.
export function callerOperatorId(params: CallerScope): number | undefined {
  return params.operator_id || undefined;
}

// Fenêtre des routes « par jour » : de la date (ou aujourd'hui) moins 2 mois, à la date.
export function dayWindow(date?: Date): { from: string; to: string } {
  const end = date ? new Date(date) : new Date();
  const to = end.toISOString().split("T")[0];
  end.setMonth(end.getMonth() - 2);
  return { from: end.toISOString().split("T")[0], to };
}
