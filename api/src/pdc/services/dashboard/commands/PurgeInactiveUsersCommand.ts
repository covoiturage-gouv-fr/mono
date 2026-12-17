import { command, type CommandInterface, ConfigInterfaceResolver } from "#/ilos/common/index.ts";
import { errorCode, formatTaggedLine, taggedLogger } from "#/lib/logger/tagged.ts";
import { auditLog } from "#/pdc/proxy/audit.ts";
import { MailerInterfaceResolver } from "#/pdc/providers/notification/index.ts";
import { SessionRepository } from "#/pdc/services/auth/providers/SessionRepository.ts";
import { UsersRepositoryInterfaceResolver } from "#/pdc/services/dashboard/interfaces/UsersRepositoryInterface.ts";

const log = taggedLogger("[purge]", { maxLength: 512 });

interface Options {
  inactivity: string;
  grace: string;
  appUrl?: string;
  dryRun: boolean;
}

// Garde-fou : sans Brevo, le mailer ne fait que journaliser.
// On refuse de tourner, sinon on marquerait/supprimerait des comptes jamais avertis.
export function assertMailerConfigured(mailer: MailerInterfaceResolver): void {
  if (!mailer.canSend("purgeWarning")) {
    throw new Error(
      "[purge] Brevo non configuré (BREVO_API_KEY, BREVO_TEMPLATE_PURGE_WARNING) ; arrêt pour éviter de supprimer des comptes non avertis",
    );
  }
}

export class PurgeInactiveUsersCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "dashboard:purge-inactive-users",
    description: "Avertit puis supprime les comptes back-office inactifs (RGPD)",
    options: [
      { signature: "--inactivity <inactivity>", description: "Seuil d'inactivité (interval PG)", default: "12 months" },
      { signature: "--grace <grace>", description: "Durée du préavis (interval PG)", default: "7 days" },
      { signature: "--app-url <appUrl>", description: "URL de reconnexion (défaut : APP_APP_URL)" },
      { signature: "--dry-run", description: "N'envoie rien et ne supprime rien, log seulement" },
    ],
  });
  static readonly inject = [
    ConfigInterfaceResolver,
    UsersRepositoryInterfaceResolver,
    MailerInterfaceResolver,
    SessionRepository,
  ] as const;

  private config: ConfigInterfaceResolver;
  private usersRepository: UsersRepositoryInterfaceResolver;
  private mailer: MailerInterfaceResolver;
  private sessionRepository: SessionRepository;
  constructor(
    config: ConfigInterfaceResolver,
    usersRepository: UsersRepositoryInterfaceResolver,
    mailer: MailerInterfaceResolver,
    sessionRepository: SessionRepository,
  ) {
    this.config = config;
    this.usersRepository = usersRepository;
    this.mailer = mailer;
    this.sessionRepository = sessionRepository;
  }

  public async call(options: Options): Promise<string> {
    assertMailerConfigured(this.mailer);
    const appUrl = options.appUrl || this.config.get<string | undefined>("app_url", undefined);
    if (!appUrl) {
      throw new Error("[purge] URL de reconnexion manquante (--app-url ou APP_APP_URL) ; arrêt avant tout envoi");
    }

    // Phase 1 — avertir
    const toWarn = await this.usersRepository.findUsersToWarn(options.inactivity);
    let warned = 0;
    for (const user of toWarn) {
      const fullname = `${user.firstname ?? ""} ${user.lastname ?? ""}`.trim() || user.email;
      try {
        if (options.dryRun) {
          log.info("would warn", { id: user._id, dry_run: true });
        } else {
          await this.mailer.send({
            template: "purgeWarning",
            to: { email: user.email, name: fullname },
            params: { fullname, login_url: appUrl },
          });
          // Si markUserWarned throw ici, warned peut sous-compter (sens sûr : l'utilisateur sera réavertit, jamais supprimé à tort).
          await this.usersRepository.markUserWarned(user._id);
          warned++;
          auditLog.info("dashboard:purgeInactiveUsers", {
            outcome: "ok",
            transport: "internal",
            result: "warned",
            id: user._id,
          });
        }
      } catch (e) {
        log.error("warn failed", { id: user._id, error: errorCode(e) });
      }
    }

    // Phase 2 — supprimer
    // Suppression atomique (DELETE ... RETURNING avec les mêmes filtres) pour éviter
    // toute course entre une sélection et une suppression : un compte reconnecté pendant
    // le run n'est pas supprimé. En dry-run on se contente de lister les candidats.
    let candidates = 0;
    let deleted = 0;
    let sessions = 0;
    if (options.dryRun) {
      const toDelete = await this.usersRepository.findUsersToDelete(options.grace);
      candidates = toDelete.length;
      for (const user of toDelete) {
        log.info("would delete", { id: user._id, dry_run: true });
      }
    } else {
      const removed = await this.usersRepository.deleteInactiveUsers(options.grace);
      deleted = removed.length;
      candidates = removed.length;
      for (const user of removed) {
        auditLog.info("dashboard:purgeInactiveUsers", {
          outcome: "ok",
          transport: "internal",
          result: "deleted",
          id: user._id,
        });
      }
      // Un compte inactif peut encore porter un cookie valide : on ferme ses sessions (un seul SCAN).
      try {
        sessions = await this.sessionRepository.destroyByUsers(removed.map((u) => u._id));
      } catch (e) {
        log.error("session purge failed", { users: removed.length, error: errorCode(e) });
      } finally {
        // Sans fermeture, la socket Redis garde le process vivant (CronJob tué par deadline).
        await this.sessionRepository.close();
      }
    }

    const fields = {
      warned,
      to_warn: toWarn.length,
      deleted,
      sessions,
      candidates,
      dry_run: options.dryRun,
    };
    // Pas de log.info ici : commander.ts journalise déjà la valeur retournée.
    return formatTaggedLine("[purge]", "done", fields);
  }
}
