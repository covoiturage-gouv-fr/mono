import { monthsBefore } from "../synthetic/carpools.ts";
import { Prng } from "../synthetic/prng.ts";
import { FAKE_EMPLOYER_PREFIX, type FakeProfile } from "./scales.ts";

export interface HonorRow {
  created_at: string;
  type: "public" | "limited";
  employer: string;
}

export interface ExportPlan {
  uuid: string;
  email: string;
  target: "operator" | "territory" | "datagouv";
  status: "success" | "failure" | "pending";
  operator?: string;
  geo_selector: Record<string, string[]> | null;
  start_at: string;
  end_at: string;
  created_at: string;
  filename: string | null;
  file_size: number | null;
  error: string | null;
}

export interface CredentialPlan {
  operator: string;
  token_id: string;
  label: string;
}

const EXPORT_STATUSES = ["success", "failure", "pending"] as const;

function randomDate(prng: Prng, months: Date[]): Date {
  const month = prng.pick(months);
  const days = new Date(Date.UTC(month.getUTCFullYear(), month.getUTCMonth() + 1, 0)).getUTCDate();
  return new Date(
    Date.UTC(month.getUTCFullYear(), month.getUTCMonth(), prng.int(1, days), prng.int(6, 20), prng.int(0, 59)),
  );
}

/** Attestations sur l'honneur : employeur toujours renseigné, c'est le marqueur de `--reset` */
export function honorRows(profile: FakeProfile, referenceDate: Date): HonorRow[] {
  const months = monthsBefore(referenceDate, profile.months);
  return Array.from({ length: profile.honor }, (_, i) => {
    const prng = new Prng(`${profile.seed}:honor:${i}`);
    return {
      created_at: randomDate(prng, months).toISOString(),
      type: prng.weighted({ public: 70, limited: 30 }),
      employer: `${FAKE_EMPLOYER_PREFIX} ${String(prng.int(1, 40)).padStart(2, "0")}`,
    };
  });
}

function selector(codes: string[]): Record<string, string[]> {
  const result: Record<string, string[]> = {};
  for (const [type, code] of codes.map((c) => c.split(":"))) (result[type] ??= []).push(code);
  return result;
}

/** Une demande d'export par statut pour chaque administrateur (fichiers absents du bucket) */
export function exportPlans(profile: FakeProfile, referenceDate: Date): ExportPlan[] {
  const [lastMonth] = monthsBefore(referenceDate, 1);
  const territories = new Map(profile.territories.map((t) => [t.key, t]));
  const admins = profile.users.filter((u) => u.role.endsWith(".admin"));

  return admins.flatMap((user) =>
    EXPORT_STATUSES.map((status, i): ExportPlan => {
      const prng = new Prng(`${profile.seed}:export:${user.email}:${status}`);
      const uuid = prng.uuid();
      const territory = user.territory ? territories.get(user.territory) : undefined;
      return {
        uuid,
        email: user.email,
        target: user.operator ? "operator" : territory ? "territory" : "datagouv",
        status,
        operator: user.operator,
        geo_selector: territory ? selector(territory.codes) : null,
        start_at: lastMonth.toISOString(),
        end_at: referenceDate.toISOString(),
        created_at: new Date(referenceDate.getTime() - (i + 1) * 86_400_000).toISOString(),
        filename: status === "success" ? `fake/${uuid}.zip` : null,
        file_size: status === "success" ? prng.int(10_000, 5_000_000) : null,
        error: status === "failure" ? "Erreur fictive" : null,
      };
    })
  );
}

/** Identifiants des clés d'API : stables pour une graine ; les secrets, eux, sont tirés à la création */
export function credentialPlans(profile: FakeProfile): CredentialPlan[] {
  return profile.operators.flatMap((operator) =>
    Array.from({ length: profile.credentialsPerOperator }, (_, i) => ({
      operator: operator.key,
      token_id: new Prng(`${profile.seed}:credential:${operator.key}:${i}`).uuid(),
      label: `Clé fictive ${i + 1}`,
    }))
  );
}
