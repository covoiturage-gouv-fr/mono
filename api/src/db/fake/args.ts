import { parseArgs } from "node:util";
import { parseReferenceDate } from "../synthetic/profile.ts";
import { isScale, SCALE_NAMES, type ScaleName } from "./scales.ts";

// date fixe : sans --date, deux générations avec la même graine sont identiques quel que soit le jour
export const DEFAULT_DATE = "2026-12-01";

export interface FakeArgs {
  seed: string;
  scale: ScaleName;
  date: string;
  reset: boolean;
  dex: boolean;
  allowHosts: string[];
}

export function parseFakeArgs(argv: string[]): FakeArgs {
  const { values } = parseArgs({
    args: argv,
    strict: true,
    allowPositionals: false,
    options: {
      seed: { type: "string", default: "1" },
      scale: { type: "string", default: "small" },
      date: { type: "string", default: DEFAULT_DATE },
      reset: { type: "boolean", default: false },
      dex: { type: "boolean", default: false },
      "allow-host": { type: "string", multiple: true, default: [] },
    },
  });

  if (!values.seed.trim()) throw new Error("--seed ne peut pas être vide");
  if (!isScale(values.scale)) {
    throw new Error(`Échelle inconnue '${values.scale}' (${SCALE_NAMES.join(", ")})`);
  }
  parseReferenceDate(values.date);

  return {
    seed: values.seed.trim(),
    scale: values.scale,
    date: values.date,
    reset: values.reset,
    dex: values.dex,
    allowHosts: values["allow-host"],
  };
}
