import type { CreateExternalCampaign, UpdateExternalCampaign } from "@/pdc/services/dashboard/dto/ExternalCampaigns.ts";

export type ExternalCampaignStatus = "draft" | "validated";

export type ExternalCampaignRow = CreateExternalCampaign & {
  uuid: string;
  created_by_operator_id: number | null;
  created_by_territory_id: number | null;
  status: ExternalCampaignStatus;
  validated_at: Date | null;
  created_at: Date;
  updated_at: Date;
};

export type ExternalCampaignAuthor = { operator_id: number | null; territory_id: number | null };

export type ResolvedTerritory = Pick<CreateExternalCampaign, "territory_type" | "territory_code" | "territory_label">;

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
  create(data: CreateExternalCampaign, author: ExternalCampaignAuthor): Promise<{ uuid: string }>;
  update(data: UpdateExternalCampaign): Promise<void>;
  delete(uuid: string): Promise<void>;
  validate(uuid: string, updatedAt: string, userId: number | null): Promise<void>;
  resolveTerritory(territoryId: number): Promise<ResolvedTerritory | null>;
}

export abstract class ExternalCampaignsRepositoryInterfaceResolver implements ExternalCampaignsRepositoryInterface {
  async list(_params: ExternalCampaignsFilter): Promise<ExternalCampaignRow[]> {
    throw new Error();
  }
  async find(_uuid: string): Promise<ExternalCampaignRow | null> {
    throw new Error();
  }
  async create(_data: CreateExternalCampaign, _author: ExternalCampaignAuthor): Promise<{ uuid: string }> {
    throw new Error();
  }
  async update(_data: UpdateExternalCampaign): Promise<void> {
    throw new Error();
  }
  async delete(_uuid: string): Promise<void> {
    throw new Error();
  }
  async validate(_uuid: string, _updatedAt: string, _userId: number | null): Promise<void> {
    throw new Error();
  }
  async resolveTerritory(_territoryId: number): Promise<ResolvedTerritory | null> {
    throw new Error();
  }
}
