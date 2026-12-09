import type {
  CreateExternalCampaign,
  EXTERNAL_CAMPAIGN_STATUSES,
} from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";

import type { TerritorySearch } from "@/pdc/services/dashboard/helpers/externalCampaignTerritorySearch.ts";

export type ExternalCampaignStatus = (typeof EXTERNAL_CAMPAIGN_STATUSES)[number];

// Campagne prête à écrire : le libellé du territoire est déduit côté serveur, jamais lu du corps.
export type ExternalCampaignInput =
  & Omit<CreateExternalCampaign, "territory_label" | "territory_id">
  & { territory_label: string };

export type ExternalCampaignRow = ExternalCampaignInput & {
  uuid: string;
  created_by_operator_id: number | null;
  created_by_territory_id: number | null;
  created_by_user_id: number | null;
  updated_by_user_id: number | null;
  updated_by_operator_id: number | null;
  updated_by_territory_id: number | null;
  status: ExternalCampaignStatus;
  validated_at: Date | null;
  validated_by: number | null;
  rejected_at: Date | null;
  rejected_by: number | null;
  rejection_reason: string | null;
  published_at: Date | null;
  published_by: number | null;
  created_at: Date;
  updated_at: Date;
};

// Qui agit : l'utilisateur (absent pour une clé d'API) et son périmètre (opérateur ou territoire, aucun pour l'équipe RPC).
export type ExternalCampaignActor = { user_id: number | null; operator_id: number | null; territory_id: number | null };

export type ResolvedTerritory = Pick<ExternalCampaignInput, "territory_type" | "territory_code" | "territory_label">;

// Territoire proposé à la déclaration : toujours accepté par `territoryLabel`.
export type TerritorySearchResult = Pick<ResolvedTerritory, "territory_type" | "territory_code" | "territory_label">;

export type ExternalCampaignsFilter = {
  uuid?: string;
  // campagnes où cet opérateur est listé
  operator_id?: number;
  // campagnes saisies par ce territoire ou portant sur lui
  territory?: { id: number; resolved: Pick<ResolvedTerritory, "territory_type" | "territory_code"> | null };
  limit?: number;
  offset?: number;
};

export interface ExternalCampaignsRepositoryInterface {
  list(params: ExternalCampaignsFilter): Promise<ExternalCampaignRow[]>;
  find(uuid: string): Promise<ExternalCampaignRow | null>;
  create(data: ExternalCampaignInput, author: ExternalCampaignActor): Promise<{ uuid: string }>;
  // Renvoie le statut après modification ; `allowPublished` : seule l'équipe RPC modifie une campagne publiée.
  update(
    data: ExternalCampaignInput & { uuid: string },
    actor: ExternalCampaignActor,
    allowPublished: boolean,
  ): Promise<{ status: ExternalCampaignStatus }>;
  delete(uuid: string, actor: ExternalCampaignActor, allowPublished: boolean): Promise<void>;
  validate(uuid: string, updatedAt: string, userId: number | null): Promise<void>;
  reject(uuid: string, updatedAt: string, reason: string, userId: number | null): Promise<void>;
  publish(uuid: string, updatedAt: string, userId: number | null): Promise<void>;
  resolveTerritory(territoryId: number): Promise<ResolvedTerritory | null>;
  // Libellé du référentiel (geo.perimeters le plus récent, ou territory_group pour `custom`), null si le code est inconnu.
  territoryLabel(type: ExternalCampaignInput["territory_type"], code: string): Promise<string | null>;
  searchTerritories(search: TerritorySearch): Promise<TerritorySearchResult[]>;
  unknownOperatorIds(ids: number[]): Promise<number[]>;
}

export abstract class ExternalCampaignsRepositoryInterfaceResolver implements ExternalCampaignsRepositoryInterface {
  async list(_params: ExternalCampaignsFilter): Promise<ExternalCampaignRow[]> {
    throw new Error();
  }
  async find(_uuid: string): Promise<ExternalCampaignRow | null> {
    throw new Error();
  }
  async create(_data: ExternalCampaignInput, _author: ExternalCampaignActor): Promise<{ uuid: string }> {
    throw new Error();
  }
  async update(
    _data: ExternalCampaignInput & { uuid: string },
    _actor: ExternalCampaignActor,
    _allowPublished: boolean,
  ): Promise<{ status: ExternalCampaignStatus }> {
    throw new Error();
  }
  async delete(_uuid: string, _actor: ExternalCampaignActor, _allowPublished: boolean): Promise<void> {
    throw new Error();
  }
  async validate(_uuid: string, _updatedAt: string, _userId: number | null): Promise<void> {
    throw new Error();
  }
  async reject(_uuid: string, _updatedAt: string, _reason: string, _userId: number | null): Promise<void> {
    throw new Error();
  }
  async publish(_uuid: string, _updatedAt: string, _userId: number | null): Promise<void> {
    throw new Error();
  }
  async resolveTerritory(_territoryId: number): Promise<ResolvedTerritory | null> {
    throw new Error();
  }
  async territoryLabel(_type: ExternalCampaignInput["territory_type"], _code: string): Promise<string | null> {
    throw new Error();
  }
  async searchTerritories(_search: TerritorySearch): Promise<TerritorySearchResult[]> {
    throw new Error();
  }
  async unknownOperatorIds(_ids: number[]): Promise<number[]> {
    throw new Error();
  }
}
