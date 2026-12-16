import { ConfigInterfaceResolver, type ContextType, handler, InvalidParamsException } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "#/pdc/providers/middleware/index.ts";
import {
  MANAGE_SCOPES_PERMISSION,
  roleFamily,
  userScopeGuardMiddleware,
} from "#/pdc/services/dashboard/middlewares/UserScopeGuardMiddleware.ts";
import { CreateUser } from "#/pdc/services/dashboard/dto/Users.ts";
import { BrevoProviderInterfaceResolver } from "#/pdc/services/dashboard/interfaces/BrevoProviderInterface.ts";
import { OperatorsRepositoryInterfaceResolver } from "#/pdc/services/dashboard/interfaces/OperatorsRepositoryInterface.ts";
import { TerritoriesRepositoryInterfaceResolver } from "#/pdc/services/dashboard/interfaces/TerritoriesRepositoryInterface.ts";
import { UsersRepositoryInterfaceResolver } from "#/pdc/services/dashboard/interfaces/UsersRepositoryInterface.ts";

const log = taggedLogger("[users]");

export type ResultInterface = {
  success: boolean;
  message: string;
  id: number;
};

export class CreateUserAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "createUser",
    middlewares: [
      ["validate", CreateUser],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.user.create",
        territory: "territory.user.create",
        operator: "operator.user.create",
      }),
      userScopeGuardMiddleware(),
    ],
    apiRoute: {
      path: "/dashboard/user",
      action: "dashboard:createUser",
      method: "POST",
    },
  });
  static readonly inject = [
    UsersRepositoryInterfaceResolver,
    OperatorsRepositoryInterfaceResolver,
    TerritoriesRepositoryInterfaceResolver,
    BrevoProviderInterfaceResolver,
    ConfigInterfaceResolver,
  ] as const;

  private repository: UsersRepositoryInterfaceResolver;
  private operatorsRepository: OperatorsRepositoryInterfaceResolver;
  private territoriesRepository: TerritoriesRepositoryInterfaceResolver;
  private brevoProvider: BrevoProviderInterfaceResolver;
  private config: ConfigInterfaceResolver;
  constructor(
    repository: UsersRepositoryInterfaceResolver,
    operatorsRepository: OperatorsRepositoryInterfaceResolver,
    territoriesRepository: TerritoriesRepositoryInterfaceResolver,
    brevoProvider: BrevoProviderInterfaceResolver,
    config: ConfigInterfaceResolver,
  ) {
    super();
    this.repository = repository;
    this.operatorsRepository = operatorsRepository;
    this.territoriesRepository = territoriesRepository;
    this.brevoProvider = brevoProvider;
    this.config = config;
  }

  public override async handle(params: CreateUser, context: ContextType): Promise<ResultInterface> {
    const data = this.scopedPayload(params, context);
    this.assertRoleMatchesScope(data);
    const result = await this.repository.createUser(data);

    // L'échec de l'e-mail d'invitation ne remet pas en cause la création du compte.
    try {
      const siret = data.login_siret || await this.getSiretForUser(data.operator_id, data.territory_id);
      await this.brevoProvider.sendWelcomeEmail({
        email: data.email,
        siret: siret || "",
        login_url: this.config.get("app_url"),
      });
    } catch (e) {
      log.error("welcome email failed", { id: result.id, error: errorCode(e) });
    }

    return result;
  }

  /**
   * Le périmètre du compte créé vient de la **session**, pas du corps de la requête.
   *
   * `CreateUser` accepte `territory_id` / `operator_id`, et la recopie depuis le contexte
   * préserve la valeur fournie : sans cela, un administrateur de territoire pourrait créer
   * un compte rattaché à un territoire qui n'est pas le sien.
   */
  private scopedPayload(params: CreateUser, context: ContextType): CreateUser {
    const caller = context?.call?.user;
    const permissions = (caller?.permissions ?? []) as string[];
    if (permissions.includes(MANAGE_SCOPES_PERMISSION)) return params;

    if (caller?.operator_id != null) {
      return { ...params, operator_id: caller.operator_id, territory_id: null };
    }
    if (caller?.territory_id != null) {
      return { ...params, territory_id: caller.territory_id, operator_id: null };
    }
    // Ni périmètre ni permission d'administration : aucun rattachement possible (fail-closed).
    return { ...params, operator_id: null, territory_id: null };
  }

  // Le DTO ne voit pas la session : la cohérence rôle / périmètre se vérifie après scopedPayload.
  private assertRoleMatchesScope(data: CreateUser): void {
    const family = roleFamily(data.role);
    if (family === "operator" && !data.operator_id) {
      throw new InvalidParamsException("Un opérateur est requis pour ce rôle");
    }
    if (family === "territory" && data.operator_id) {
      throw new InvalidParamsException("Un rôle territoire ne peut pas être rattaché à un opérateur");
    }
    if (family === "territory" && !data.scopes?.length && !data.territory_id) {
      throw new InvalidParamsException("Un territoire est requis pour ce rôle");
    }
  }

  private async getSiretForUser(
    operatorId?: number | null,
    territoryId?: number | null,
  ): Promise<string | null> {
    if (operatorId) {
      const operator = await this.operatorsRepository.getOperatorById(operatorId);
      return operator?.siret || null;
    }

    if (territoryId) {
      const territory = await this.territoriesRepository.getTerritoryById(territoryId);
      return territory?.siret || null;
    }

    return null;
  }
}
