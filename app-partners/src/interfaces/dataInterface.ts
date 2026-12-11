export interface UsersInterface {
  meta: {
    page: number;
    total: number;
    totalPages: number;
  };
  data: {
    id?: number;
    firstname: string;
    lastname: string;
    email: string;
    operator_id?: number;
    territory_id?: number;
    role: string;
    login_siret?: string | null;
    scopes?: UserScopeInput[];
    // Nombre total de périmètres du compte, indépendant du filtre de périmètre de l'appelant.
    scopes_count?: number;
  }[];
}

// Périmètre édité dans le formulaire user (réservé registry.admin côté API).
export interface UserScopeInput {
  operator_id?: number;
  territory_id?: number;
  is_default?: boolean;
  // Lecture seule (liste) : retirés par userFormSchema avant envoi.
  territory_name?: string | null;
  siret?: string | null;
}

export interface Company {
  _id: number;
  siret: string;
}

export enum TerritoryCodeEnum {
  Arr = "arr",
  City = "com",
  CityGroup = "epci",
  Mobility = "aom",
  Region = "reg",
  District = "dep",
  Network = "reseau",
  Country = "country",
}

export interface TerritorySelectorsInterface {
  [TerritoryCodeEnum.Arr]?: string[];
  [TerritoryCodeEnum.City]?: string[];
  [TerritoryCodeEnum.Mobility]?: string[];
  [TerritoryCodeEnum.District]?: string[];
  [TerritoryCodeEnum.CityGroup]?: string[];
  [TerritoryCodeEnum.Region]?: string[];
  [TerritoryCodeEnum.Country]?: string[];
  // territory_id d'un territoire custom, résolu en arrondissements par l'API d'export
  custom?: string[];
}

export interface Territory extends Record<string, unknown> {
  _id?: number;
  name: string;
  siret: string;
}

export interface TerritoriesInterface extends Record<string, unknown> {
  meta: {
    pagination: {
      limit: number;
      offset: number;
      total: number;
    };
  };
  data: Territory[];
}

export interface OperatorTokenInterface extends Record<string, unknown> {
  token_id: string;
  operator_id: number;
  role: string;
  label: string | null;
  // null = clé antérieure à la fonctionnalité
  created_at: string | null;
  // null = jamais vue ; mis à jour au plus une fois par heure
  last_used_at: string | null;
  created_by: { firstname: string | null; lastname: string | null; rpc_team: boolean } | null;
}

export interface CreateTokenResponseInterface {
  access_key: string;
  secret_key: string;
}

export interface OperatorsInterface {
  meta: {
    page: number;
    total: number;
    totalPages: number;
  };
  data: {
    id?: number;
    name: string;
    siret: string;
  }[];
}

export interface CampaignsInterface {
  _id: string;
  start_date: Date;
  end_date: Date;
  territory_id: string;
  territory_name: string;
  name: string;
  description: string;
  unit: string;
  status: string;
  handler: string;
  incentive_sum: number;
  max_amount: number;
  territory_selector: TerritorySelectorsInterface;
}

export interface CampaignsListInterface {
  meta: {
    page: number;
    total: number;
    totalPages: number;
  };
  data: CampaignsInterface[];
}
