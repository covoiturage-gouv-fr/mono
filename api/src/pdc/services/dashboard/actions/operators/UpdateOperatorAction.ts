import { type ContextType, ForbiddenException, handler, NotFoundException } from "@/ilos/common/index.ts";
import { Action as AbstractAction } from "@/ilos/core/index.ts";
import { copyGroupIdAndApplyGroupPermissionMiddlewares } from "@/pdc/providers/middleware/index.ts";
import { UpdateOperator } from "@/pdc/services/dashboard/dto/Operators.ts";
import { OperatorsRepositoryInterfaceResolver } from "@/pdc/services/dashboard/interfaces/OperatorsRepositoryInterface.ts";
export type ResultInterface = {
  success: boolean;
  message: string;
};

export class UpdateOperatorAction extends AbstractAction {
  static readonly ilos = handler({
    service: "dashboard",
    method: "updateOperator",
    middlewares: [
      ["validate", UpdateOperator],
      ...copyGroupIdAndApplyGroupPermissionMiddlewares({
        registry: "registry.operator.update",
        operator: "operator.operator.update",
      }),
    ],
    apiRoute: {
      path: "/dashboard/operator",
      action: "dashboard:updateOperator",
      method: "PUT",
    },
  });
  static readonly inject = [OperatorsRepositoryInterfaceResolver] as const;

  private repository: OperatorsRepositoryInterfaceResolver;
  constructor(repository: OperatorsRepositoryInterfaceResolver) {
    super();
    this.repository = repository;
  }

  public override async handle(data: UpdateOperator, context: ContextType): Promise<ResultInterface> {
    const isRegistry = this.assertOwnOperator(data.id, context);
    const current = await this.repository.getOperatorById(data.id);
    if (!current) throw new NotFoundException("Opérateur introuvable");
    // Le SIRET est une donnée de référence : seul le registre le modifie.
    if (!isRegistry && data.siret !== current.siret) {
      throw new ForbiddenException("Modification du SIRET réservée au registre");
    }
    // Hors registre, le SIRET n'est pas réécrit : une valeur lue plus tôt ne doit pas écraser celle du registre.
    return this.repository.updateOperator(isRegistry ? data : { id: data.id, name: data.name });
  }

  /**
   * L'opérateur modifié doit être celui de l'appelant.
   *
   * Le contrôle de périmètre porte sur `operator_id`, que le DTO ne déclare pas : il est donc
   * recopié depuis la session et se compare à lui-même. L'identifiant réellement modifié, `id`,
   * n'était vérifié nulle part.
   */
  private assertOwnOperator(targetId: number, context: ContextType): boolean {
    const caller = context?.call?.user;
    const permissions = (caller?.permissions ?? []) as string[];
    if (permissions.includes("registry.operator.update")) return true;

    if (caller?.operator_id !== targetId) {
      throw new ForbiddenException("Invalid permissions");
    }
    return false;
  }
}
