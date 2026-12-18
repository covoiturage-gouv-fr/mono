import process from "node:process";
import { command, type CommandInterface } from "#/ilos/common/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import { CarpoolAcquisitionService } from "#/pdc/providers/carpool/index.ts";
import { CarpoolRequestRepository } from "#/pdc/providers/carpool/repositories/CarpoolRequestRepository.ts";
import {
  assertDistinctDatabases,
  assertShadowEnv,
  parseInstant,
  shadowSourcePool,
} from "#/pdc/providers/shadow/source.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import { PgRequestSource, serviceTarget } from "../shadow/pgReplay.ts";
import { flatten, replay } from "../shadow/replay.ts";

const log = taggedLogger("[shadow]");
const BATCH_SIZE = 500;

type Options = { from: string; to?: string; rate?: number; dryRun: boolean };

export class ShadowReplayCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "shadow:replay",
    description: "Replay carpool_v2.requests of the source database (APP_ENV=shadow only)",
    options: [
      { signature: "--from <datetime>", description: "first request created_at, ISO 8601 with time zone (required)" },
      { signature: "--to <datetime>", description: "excluded upper bound on created_at, ISO 8601 with time zone" },
      { signature: "--rate <rps>", description: "max requests per second", coerce: Number },
      { signature: "--dry-run", description: "read and count, write nothing", default: false },
    ],
  });
  static readonly inject = [CarpoolAcquisitionService, CarpoolRequestRepository, PostgresConnection] as const;

  protected service: CarpoolAcquisitionService;
  protected requests: CarpoolRequestRepository;
  protected connection: PostgresConnection;
  // Commander passe (options, Command) à call() : l'environnement ne peut pas être un argument.
  env: Record<string, string | undefined> = process.env;

  constructor(service: CarpoolAcquisitionService, requests: CarpoolRequestRepository, connection: PostgresConnection) {
    this.service = service;
    this.requests = requests;
    this.connection = connection;
  }

  public async call(options: Options): Promise<string> {
    const env = this.env;
    assertShadowEnv(env);
    if (!options.from) throw new Error("--from est obligatoire");
    const from = parseInstant(options.from, "--from");
    const to = options.to ? parseInstant(options.to, "--to") : undefined;
    if (to && to <= from) throw new Error("--to doit être postérieur à --from");
    if (options.rate !== undefined && !(options.rate > 0)) throw new Error("--rate doit être un nombre positif");

    const pool = shadowSourcePool(env);
    try {
      await assertDistinctDatabases(pool, this.connection.getClient());
      log.info("start", { from, to, rate: options.rate, dry_run: options.dryRun });
      const counters = await replay(
        new PgRequestSource(pool),
        serviceTarget(this.service, this.requests),
        { from, to, rate: options.rate, dryRun: options.dryRun, batchSize: BATCH_SIZE },
      );
      log.info("done", flatten(counters));
      return JSON.stringify(counters);
    } finally {
      await pool.end();
    }
  }
}
