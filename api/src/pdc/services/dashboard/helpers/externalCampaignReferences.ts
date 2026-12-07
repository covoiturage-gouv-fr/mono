import { InvalidParamsException } from "@/ilos/common/index.ts";
import type {
  ExternalCampaignInput,
  ExternalCampaignsRepositoryInterface,
  ResolvedTerritory,
} from "@/pdc/services/dashboard/interfaces/ExternalCampaignsRepositoryInterface.ts";

type Territory = Pick<ExternalCampaignInput, "territory_type" | "territory_code">;

// Territoire déclaré dans le corps : le code doit exister dans le référentiel, dont vient le libellé.
export async function resolveDeclaredTerritory(
  repository: Pick<ExternalCampaignsRepositoryInterface, "territoryLabel">,
  { territory_type, territory_code }: Territory,
): Promise<ResolvedTerritory> {
  const territory_label = await repository.territoryLabel(territory_type, territory_code);
  if (territory_label === null) {
    throw new InvalidParamsException([
      territory_type === "custom"
        ? "territory_code : Territoire RPC inconnu"
        : `territory_code : Code inconnu dans le référentiel géographique pour le type ${territory_type}`,
    ]);
  }
  return { territory_type, territory_code, territory_label };
}

export async function assertOperatorsExist(
  repository: Pick<ExternalCampaignsRepositoryInterface, "unknownOperatorIds">,
  operatorIds: number[],
): Promise<void> {
  if (operatorIds.length === 0) return;
  const unknown = await repository.unknownOperatorIds(operatorIds);
  if (unknown.length) throw new InvalidParamsException([`operator_ids : Opérateurs inconnus : ${unknown.join(", ")}`]);
}
