import { command, type CommandInterface } from "#/ilos/common/index.ts";
import { auditLog } from "#/pdc/proxy/audit.ts";
import { UserRepository } from "#/pdc/services/auth/providers/UserRepository.ts";

interface Options {
  email: string;
}

export class UnlinkProConnectCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "user:unlink-proconnect",
    description: "Délie un compte de son identité ProConnect (relié de nouveau au prochain login)",
    options: [{ signature: "--email <email>", description: "E-mail du compte" }],
  });
  static readonly inject = [UserRepository] as const;

  private userRepository: UserRepository;
  constructor(userRepository: UserRepository) {
    this.userRepository = userRepository;
  }

  public async call(options: Options): Promise<string> {
    if (!options.email?.trim()) throw new Error("[proconnect] --email obligatoire");
    const ids = await this.userRepository.unlinkProConnect(options.email);
    if (!ids.length) throw new Error("[proconnect] aucun compte pour cet e-mail");
    for (const user_id of ids) {
      auditLog.info("auth:proconnect_unlink", { outcome: "ok", transport: "internal", user_id });
    }
    return `[proconnect] compte(s) délié(s) : ${ids.join(", ")}`;
  }
}
