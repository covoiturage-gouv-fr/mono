import { OperatorsEnum } from "#/pdc/services/policy/interfaces/engine/OperatorsEnum.ts";
import { Prng } from "../synthetic/prng.ts";
import { luhnKey } from "../synthetic/siret.ts";
import type { SyntheticCampaign, SyntheticProfile, SyntheticTerritory, SyntheticUser } from "../synthetic/types.ts";
import { FIRSTNAMES, LASTNAMES, OPERATOR_NAMES } from "./names.ts";

export const SCALE_NAMES = ["small", "medium", "large"] as const;
export type ScaleName = (typeof SCALE_NAMES)[number];

export interface Scale {
  operators: number;
  territories: number;
  months: number;
  perTerritoryPerMonth: number;
  identitiesPerOperator: number;
  honor: number;
  credentialsPerOperator: number;
}

export const SCALES: Record<ScaleName, Scale> = {
  small: {
    operators: 2,
    territories: 2,
    months: 3,
    perTerritoryPerMonth: 50,
    identitiesPerOperator: 20,
    honor: 30,
    credentialsPerOperator: 1,
  },
  medium: {
    operators: 4,
    territories: 3,
    months: 6,
    perTerritoryPerMonth: 400,
    identitiesPerOperator: 200,
    honor: 300,
    credentialsPerOperator: 2,
  },
  large: {
    operators: 6,
    territories: 4,
    months: 12,
    perTerritoryPerMonth: 3_000,
    identitiesPerOperator: 1_000,
    honor: 3_000,
    credentialsPerOperator: 3,
  },
};

// Marqueurs des données fictives : `--reset` ne supprime que ce qui les porte
export const FAKE_SIREN_PREFIX = "000009";
export const FAKE_EMAIL_DOMAIN = "rpc-fake.example.com";
export const FAKE_EMPLOYER_PREFIX = "Entreprise fictive";
export const FAKE_JOURNEY_PREFIX = "fake-";

// Les handlers de campagne ne retiennent un opérateur que par son UUID (OperatorsEnum) : noms et SIRET restent fictifs
const OPERATOR_UUIDS = [
  OperatorsEnum.COVOIT_IDFM,
  OperatorsEnum.ECOV,
  OperatorsEnum.BLABLACAR_DAILY,
  OperatorsEnum.KAROS,
  OperatorsEnum.MOBICOOP,
  OperatorsEnum.KLAXIT,
];

interface TerritoryTemplate {
  key: string;
  name: string;
  codes: string[];
  campaigns: SyntheticCampaign[];
}

// Communes réelles (db/seeds/geo.csv), noms et campagnes fictifs ; montants en centimes, fictifs
const TERRITORIES: TerritoryTemplate[] = [
  {
    key: "plateau",
    name: "Agglomération fictive du Plateau",
    codes: ["epci:200056232"],
    campaigns: [
      {
        name: "Campagne fictive du Plateau",
        handler: "covoit_idfm_2026",
        start_date: "2025-12-01T00:00:00+0100",
        end_date: "2027-01-01T00:00:00+0100",
        max_amount: 20_000_00,
      },
      {
        name: "Campagne fictive du Plateau, petit budget",
        handler: "ecov_idfm_2026",
        start_date: "2025-04-28T00:00:00+0200",
        end_date: "2027-01-01T00:00:00+0100",
        max_amount: 50_00,
      },
    ],
  },
  {
    key: "rhone",
    name: "Métropole fictive du Rhône",
    codes: ["epci:200046977"],
    campaigns: [
      {
        name: "Campagne fictive du Rhône 2025",
        handler: "grand_chatellerault_2025",
        start_date: "2025-01-01T00:00:00+0100",
        end_date: "2025-12-31T00:00:00+0100",
        max_amount: 5_000_00,
      },
      {
        name: "Campagne fictive du Rhône 2026, hors zone",
        handler: "grand_chatellerault_2026",
        start_date: "2026-01-01T00:00:00+0100",
        end_date: "2027-01-01T00:00:00+0100",
        max_amount: 5_000_00,
      },
    ],
  },
  {
    key: "nord",
    name: "Communauté fictive du Nord",
    codes: ["epci:200093201"],
    campaigns: [
      {
        name: "Campagne fictive du Nord",
        handler: "rennes_2025",
        start_date: "2025-01-01T00:00:00+0100",
        end_date: "2027-12-31T00:00:00+0100",
        max_amount: 1_000_00,
      },
    ],
  },
  {
    key: "littoral",
    name: "Agglomération fictive du Littoral",
    codes: ["epci:249730045", "epci:200027548"],
    campaigns: [],
  },
];

export interface ExtraScope {
  email: string;
  territory: string;
}

export interface FakeProfile extends SyntheticProfile {
  scale: ScaleName;
  honor: number;
  credentialsPerOperator: number;
  extraScopes: ExtraScope[];
}

export function isScale(value: string): value is ScaleName {
  return (SCALE_NAMES as readonly string[]).includes(value);
}

/** SIRET valide et fictif : SIREN `000009xx` + clé, NIC `0001` + clé */
export function fakeSiret(index: number): string {
  if (!Number.isInteger(index) || index < 0 || index > 99) throw new Error(`Index de SIRET hors plage : ${index}`);
  const base = `${FAKE_SIREN_PREFIX}${String(index).padStart(2, "0")}`;
  const siren = base + luhnKey(base);
  return `${siren}0001${luhnKey(`${siren}0001`)}`;
}

function fakeUser(
  seed: string,
  local: string,
  role: string,
  scope: { operator?: string; territory?: string; login_siret?: string } = {},
): SyntheticUser {
  const email = `${local}@${FAKE_EMAIL_DOMAIN}`;
  const prng = new Prng(`${seed}:user:${email}`);
  return { email, firstname: prng.pick(FIRSTNAMES), lastname: prng.pick(LASTNAMES), role, ...scope };
}

/** Profil complet d'une échelle : même graine, même échelle et même date, même profil */
export function buildFakeProfile(seed: string, scale: ScaleName, referenceDate: string): FakeProfile {
  const params = SCALES[scale];
  const profileSeed = `fake:${seed}`;

  const operators = OPERATOR_NAMES.slice(0, params.operators).map((name, i) => ({
    key: name.toLowerCase(),
    name: `Opérateur fictif ${name}`,
    legal_name: `OPERATEUR FICTIF ${name.toUpperCase()} SAS`,
    siret: fakeSiret(i),
    uuid: OPERATOR_UUIDS[i],
  }));

  const territories: SyntheticTerritory[] = TERRITORIES.slice(0, params.territories).map((t, i) => ({
    ...t,
    legal_name: t.name.toUpperCase(),
    siret: fakeSiret(50 + i),
    operators: operators.map((o) => o.key),
  }));

  const users: SyntheticUser[] = [
    fakeUser(profileSeed, "registre.admin", "registry.admin"),
    // seul registry.admin se connecte sans contrôle de SIREN
    fakeUser(profileSeed, "registre.agent", "registry.user", { login_siret: fakeSiret(99) }),
    ...operators.flatMap((o) => [
      fakeUser(profileSeed, `${o.key}.admin`, "operator.admin", { operator: o.key, login_siret: o.siret }),
      fakeUser(profileSeed, `${o.key}.agent`, "operator.user", { operator: o.key, login_siret: o.siret }),
    ]),
    ...territories.flatMap((t) => [
      fakeUser(profileSeed, `${t.key}.admin`, "territory.admin", { territory: t.key, login_siret: t.siret }),
      fakeUser(profileSeed, `${t.key}.agent`, "territory.user", { territory: t.key, login_siret: t.siret }),
    ]),
    fakeUser(profileSeed, `${territories[0].key}.demo`, "territory.demo", {
      territory: territories[0].key,
      login_siret: territories[0].siret,
    }),
  ];

  // agent du premier territoire rattaché aussi au second : utilisateur multi-territoire
  const extraScopes = [{ email: `${territories[0].key}.agent@${FAKE_EMAIL_DOMAIN}`, territory: territories[1].key }];

  return {
    name: `fake-${scale}`,
    scale,
    seed: profileSeed,
    allowedEnvs: ["local"],
    referenceDate,
    months: params.months,
    operators,
    territories,
    users,
    carpools: {
      perTerritoryPerMonth: params.perTerritoryPerMonth,
      identitiesPerOperator: params.identitiesPerOperator,
      anomalyRate: 0.03,
      statusWeights: { ok: 80, fraud_error: 6, anomaly_error: 4, expired: 6, canceled: 4 },
    },
    honor: params.honor,
    credentialsPerOperator: params.credentialsPerOperator,
    extraScopes,
  };
}
