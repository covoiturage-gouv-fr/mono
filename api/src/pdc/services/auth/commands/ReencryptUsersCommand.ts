import { command, type CommandInterface } from "#/ilos/common/index.ts";
import { formatTaggedLine, type TaggedFields, taggedLogger } from "#/lib/logger/tagged.ts";
import { auditLog } from "#/pdc/proxy/audit.ts";
import {
  type BatchResult,
  UserPersonalDataRepository,
  type VersionCounts,
} from "#/pdc/services/auth/providers/UserPersonalDataRepository.ts";

const log = taggedLogger("[reencrypt]", { maxLength: 512 });
const MAX_BATCH = 100_000;

interface Options {
  batch: string | number;
  dryRun: boolean;
}

const perVersion = (prefix: string, counts: VersionCounts): TaggedFields =>
  Object.fromEntries(Object.entries(counts).map(([v, n]) => [`${prefix}_v${v}`, n]));

export class ReencryptUsersCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "user:reencrypt",
    description: "Chiffre les données des comptes à la version de clé courante (migration et rotation, idempotent)",
    options: [
      { signature: "--batch <batch>", description: "Taille des lots", default: "500" },
      { signature: "--dry-run", description: "Compte seulement, n'écrit rien" },
    ],
  });
  static readonly inject = [UserPersonalDataRepository] as const;

  private repository: UserPersonalDataRepository;
  constructor(repository: UserPersonalDataRepository) {
    this.repository = repository;
  }

  public async call(options: Options): Promise<string> {
    const batch = Number(options.batch);
    if (!Number.isInteger(batch) || batch < 1 || batch > MAX_BATCH) {
      throw new Error(`[reencrypt] --batch doit être un entier entre 1 et ${MAX_BATCH}`);
    }
    const { repository } = this;
    const current = repository.currentVersion;
    const before = await repository.countByVersion();

    const newer = Object.keys(before).map(Number).filter((v) => v > current);
    if (newer.length) {
      throw new Error(
        `[reencrypt] version d'écriture ${current} inférieure aux versions stockées (${newer.join(", ")}) : ` +
          "rétrograder est refusé (et repasser en clair écrirait en clair)",
      );
    }

    const toCopy = await repository.countLegacyToCopy();
    if (options.dryRun) {
      return formatTaggedLine("[reencrypt]", "done", {
        current,
        dry_run: true,
        to_copy: toCopy,
        to_reencrypt: await repository.countOutdated(),
        ...perVersion("before", before),
      });
    }

    const failed: number[] = [];
    const copy = await this.drain((after) => repository.copyLegacyBatch(after, batch), batch, failed);
    const reencrypt = await this.drain((after) => repository.reencryptBatch(after, batch), batch, failed);

    const cleared = current >= 2
      ? await this.drain((after) => repository.clearLegacyBatch(after, batch), batch, failed)
      : 0;

    const after = await repository.countByVersion();
    const remaining = await repository.countOutdated();
    const legacyLeft = current >= 2 ? await repository.countLegacyLeft() : 0;
    const fields = {
      current,
      dry_run: false,
      copied: copy,
      reencrypted: reencrypt,
      cleared,
      failed: failed.length,
      remaining,
      legacy_left: legacyLeft,
      ...perVersion("before", before),
      ...perVersion("after", after),
    };
    for (const user_id of failed) log.error("account not processed", { user_id });
    auditLog.info("auth:reencrypt_users", {
      outcome: failed.length || remaining || legacyLeft ? "error" : "ok",
      transport: "internal",
      ...fields,
    });

    const line = formatTaggedLine("[reencrypt]", "done", fields);
    if (failed.length || remaining || legacyLeft) throw new Error(line);
    return line;
  }

  // Parcourt les lots par identifiant croissant ; une ligne en échec reste en base mais n'est pas revue.
  private async drain(run: (after: number) => Promise<BatchResult>, batch: number, failed: number[]): Promise<number> {
    let after = 0;
    let done = 0;
    for (;;) {
      const result = await run(after);
      done += result.done;
      failed.push(...result.failed);
      if (result.scanned < batch || result.last === null) return done;
      after = result.last;
    }
  }
}
