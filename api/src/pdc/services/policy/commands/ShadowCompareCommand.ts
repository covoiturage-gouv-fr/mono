import { open } from "node:fs/promises";
import process from "node:process";
import { command, type CommandInterface } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import { assertShadowEnv, parseInstant, shadowSourcePool } from "#/pdc/providers/shadow/source.ts";
import { CSV_HEADER, dayWindows, diffIncentives, emptyCounts, toCsvLine } from "../shadow/compare.ts";
import { fetchIncentives, type Queryable } from "../shadow/pgCompare.ts";

const log = taggedLogger("[shadow]");

type Options = { from?: string; to?: string; out?: string };

export class ShadowCompareCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "shadow:compare",
    description: "Compare policy.incentives of the source database and the shadow database (APP_ENV=shadow only)",
    options: [
      { signature: "--from <datetime>", description: "carpool start, ISO 8601 with time zone (required)" },
      { signature: "--to <datetime>", description: "excluded carpool start upper bound (required)" },
      { signature: "--out <file>", description: "CSV of the differences (required)" },
    ],
  });
  static readonly inject = [PostgresConnection] as const;

  protected connection: PostgresConnection;
  // Commander passe (options, Command) à call() : l'environnement ne peut pas être un argument.
  env: Record<string, string | undefined> = process.env;

  constructor(connection: PostgresConnection) {
    this.connection = connection;
  }

  public async call(options: Options): Promise<string> {
    assertShadowEnv(this.env);
    if (!options.from || !options.to || !options.out) throw new Error("--from, --to et --out sont obligatoires");
    const windows = dayWindows(parseInstant(options.from, "--from"), parseInstant(options.to, "--to"));
    const source = shadowSourcePool(this.env);
    try {
      const counts = await compare(source, this.connection.getClient(), windows, options.out);
      log.info("done", counts);
      return JSON.stringify(counts);
    } finally {
      await source.end();
    }
  }
}

export async function compare(
  prod: Queryable,
  shadow: Queryable,
  windows: Array<[string, string]>,
  out: string,
): Promise<ReturnType<typeof emptyCounts>> {
  const counts = emptyCounts();
  const file = await open(out, "w", 0o600);
  try {
    await file.write(`${CSV_HEADER}\n`);
    for (const [from, to] of windows) {
      const [p, s] = await Promise.all([fetchIncentives(prod, from, to), fetchIncentives(shadow, from, to)]);
      const { diffs } = diffIncentives(p, s, counts);
      if (diffs.length) await file.write(diffs.map((d) => `${toCsvLine(d)}\n`).join(""));
      log.info("window", { from, ...counts });
    }
  } finally {
    await file.close();
  }
  return counts;
}
