import { cell } from "../simulation/csv.ts";

export type IncentiveRow = {
  policy_id: number;
  operator_id: number;
  operator_journey_id: string;
  start_datetime: string;
  amount: number;
  status: string;
};

export type DiffKind = "missing_prod" | "missing_shadow" | "amount" | "status";

export type DiffRow = {
  operator_id: number;
  operator_journey_id: string;
  policy_id: number;
  start_datetime: string;
  prod_amount?: number;
  shadow_amount?: number;
  prod_status?: string;
  shadow_status?: string;
  diff_kind: DiffKind;
};

export type CompareCounts = Record<"compared" | "matched" | DiffKind, number>;

const COLUMNS = [
  "operator_id",
  "operator_journey_id",
  "policy_id",
  "start_datetime",
  "prod_amount",
  "shadow_amount",
  "prod_status",
  "shadow_status",
  "diff_kind",
] as const satisfies ReadonlyArray<keyof DiffRow>;

export const CSV_HEADER = COLUMNS.join(",");

// CSV ouvert dans un tableur : un texte commençant par = + - @ TAB CR serait interprété comme formule.
function safeCell(value: unknown): string {
  return cell(typeof value === "string" && /^[=+\-@\t\r]/.test(value) ? `'${value}` : value);
}

export function toCsvLine(row: DiffRow): string {
  return COLUMNS.map((c) => safeCell(row[c])).join(",");
}

export function emptyCounts(): CompareCounts {
  return { compared: 0, matched: 0, missing_prod: 0, missing_shadow: 0, amount: 0, status: 0 };
}

const key = (r: IncentiveRow) => JSON.stringify([r.operator_id, r.operator_journey_id, r.policy_id]);

export function diffIncentives(
  prod: IncentiveRow[],
  shadow: IncentiveRow[],
  counts = emptyCounts(),
): { diffs: DiffRow[]; counts: CompareCounts } {
  const shadowByKey = new Map(shadow.map((r) => [key(r), r]));
  const diffs: DiffRow[] = [];
  const push = (r: IncentiveRow, kind: DiffKind, p?: IncentiveRow, s?: IncentiveRow) => {
    counts[kind]++;
    diffs.push({
      operator_id: r.operator_id,
      operator_journey_id: r.operator_journey_id,
      policy_id: r.policy_id,
      start_datetime: r.start_datetime,
      prod_amount: p?.amount,
      shadow_amount: s?.amount,
      prod_status: p?.status,
      shadow_status: s?.status,
      diff_kind: kind,
    });
  };

  for (const p of prod) {
    counts.compared++;
    const s = shadowByKey.get(key(p));
    shadowByKey.delete(key(p));
    if (!s) push(p, "missing_shadow", p);
    else if (p.amount !== s.amount) push(p, "amount", p, s);
    else if (p.status !== s.status) push(p, "status", p, s);
    else counts.matched++;
  }
  for (const s of shadowByKey.values()) {
    counts.compared++;
    push(s, "missing_prod", undefined, s);
  }
  return { diffs, counts };
}

const DAY = 86_400_000;

/** Tranches d'au plus 24 h : chaque côté tient en mémoire. */
export function dayWindows(from: string, to: string): Array<[string, string]> {
  const start = new Date(from).getTime();
  const end = new Date(to).getTime();
  if (!(end > start)) throw new Error("--to doit être postérieur à --from");
  const windows: Array<[string, string]> = [];
  for (let t = start; t < end; t += DAY) {
    windows.push([new Date(t).toISOString(), new Date(Math.min(t + DAY, end)).toISOString()]);
  }
  return windows;
}
