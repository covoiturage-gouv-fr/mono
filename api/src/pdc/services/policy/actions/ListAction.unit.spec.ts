import assert from "node:assert/strict";
import { beforeEach, describe, it } from "node:test";
import { assertRejects } from "@/lib/test/assert.ts";
import * as common from "@/ilos/common/index.ts";
import sinon, { type SinonStub } from "dep:sinon";
import type { ResultInterface as OperatorResultInterface } from "../../operator/contracts/find.contract.ts";
import { PolicyStatusEnum } from "../contracts/common/interfaces/PolicyInterface.ts";
import type { ParamsInterface, ResultInterface } from "../contracts/list.contract.ts";
import {
  OperatorsEnum,
  PolicyRepositoryProviderInterfaceResolver,
  type SerializedPolicyInterface,
} from "../interfaces/index.ts";
import { ListAction } from "./ListAction.ts";

describe("ListAction", () => {
  const operatorSession: common.ContextType = {
    channel: { service: "proxy" },
    call: { user: { role: "operator.user", operator_id: 4 } },
  };

  // injected objects
  let fakeKernelInterfaceResolver: common.KernelInterfaceResolver;
  let repository: PolicyRepositoryProviderInterfaceResolver;

  // tested
  let listAction: ListAction;

  // sinon stubs
  let kernelInterfaceResolverStub: SinonStub<
    [method: string, params: any, context: common.ContextType]
  >;
  let repositoryStub: SinonStub<
    [method: string, params: any, context: common.ContextType]
  >;

  class FakePolicyRepositoryProvider extends PolicyRepositoryProviderInterfaceResolver {
    override updateDescriptiveSheetUrl(_id: number, _descriptiveSheetUrl: string | null): Promise<void> {
      throw new Error("Method not implemented.");
    }
    find(
      _id: number,
      _territoryId?: number,
    ): Promise<SerializedPolicyInterface | undefined> {
      throw new Error("Method not implemented.");
    }
    create(
      _data: Omit<SerializedPolicyInterface, "_id">,
    ): Promise<SerializedPolicyInterface> {
      throw new Error("Method not implemented.");
    }
    patch(_data: SerializedPolicyInterface): Promise<SerializedPolicyInterface> {
      throw new Error("Method not implemented.");
    }
    delete(_id: number): Promise<void> {
      throw new Error("Method not implemented.");
    }
    findWhere(
      _search: {
        _id?: number;
        territory_id?: number | null | number[];
        status?: PolicyStatusEnum;
        datetime?: Date;
        ends_in_the_future?: boolean;
      },
    ): Promise<SerializedPolicyInterface[]> {
      throw new Error("Method not implemented.");
    }
    listApplicablePoliciesId(): Promise<number[]> {
      throw new Error("Method not implemented.");
    }
    activeOperators(_policy_id: number): Promise<number[]> {
      throw new Error("Method not implemented.");
    }
    syncIncentiveSum(_campaign_id: number): Promise<void> {
      throw new Error("Method not implemented.");
    }
    updateAllCampaignStatuses(): Promise<void> {
      throw new Error("Method not implemented.");
    }
  }

  beforeEach(() => {
    // object
    fakeKernelInterfaceResolver = new (class extends common.KernelInterfaceResolver {})();
    repository = new FakePolicyRepositoryProvider();

    // tested
    listAction = new ListAction(
      fakeKernelInterfaceResolver,
      repository,
    );

    //strub
    kernelInterfaceResolverStub = sinon.stub(
      fakeKernelInterfaceResolver,
      "call",
    );
    repositoryStub = sinon.stub(
      repository,
      "findWhere",
    );
  });

  it("(policy) ListAction: should return policy for operator even if removed from current running policy rules", async () => {
    // Arrange
    const params: ParamsInterface = {
      operator_id: 4,
    };
    const policies: SerializedPolicyInterface[] = [
      {
        _id: 1017,
        territory_id: 335,
        territory_selector: {},
        name: "Pays de la Loire 2024",
        start_date: new Date(),
        end_date: new Date(),
        tz: "Europe/Paris",
        handler: "pdll_2024",
        status: PolicyStatusEnum.ACTIVE,
        incentive_sum: 100,
      },
    ];
    const operator: OperatorResultInterface = {
      name: "Klaxit",
      legal_name: "Klaxit",
      siret: "",
      uuid: OperatorsEnum.KLAXIT,
    };

    repositoryStub.resolves(policies);
    kernelInterfaceResolverStub.resolves(operator);

    // Act
    const result: ResultInterface = await listAction.handle(params, operatorSession);

    // Assert
    assert.deepStrictEqual(result.length, 1);
    assert.deepStrictEqual(result[0]._id, 1017);
  });

  it("(policy) ListAction: should work even if allTimeOperator is not defined", async () => {
    // Arrange
    const params: ParamsInterface = {
      operator_id: 4,
    };
    const policies: SerializedPolicyInterface[] = [
      {
        _id: 99,
        territory_id: 598,
        territory_selector: {},
        name: "Pole Métropolitain du Genevois 2024",
        start_date: new Date(),
        end_date: new Date(),
        tz: "Europe/Paris",
        handler: "pmgf_late_2023",
        status: PolicyStatusEnum.FINISHED,
        incentive_sum: 100,
      },
    ];
    const operator: OperatorResultInterface = {
      name: "Klaxit",
      legal_name: "Klaxit",
      siret: "",
      uuid: OperatorsEnum.KLAXIT,
    };

    repositoryStub.resolves(policies);
    kernelInterfaceResolverStub.resolves(operator);

    // Act
    const result: ResultInterface = await listAction.handle(params, operatorSession);

    // Assert
    assert.deepStrictEqual(result.length, 1);
    assert.deepStrictEqual(result[0]._id, 99);
  });

  describe("périmètre de l'appelant", () => {
    const asUser = (user: Record<string, unknown>): common.ContextType => ({
      channel: { service: "proxy" },
      call: { user },
    });

    it("refuse un appelant sans territoire ni opérateur en session", async () => {
      repositoryStub.resolves([]);
      await assertRejects(
        () => listAction.handle({}, asUser({ role: "territory.admin", territory_id: null })),
        common.ForbiddenException,
      );
      await assertRejects(
        () => listAction.handle({ territory_id: 1 }, asUser({ role: "operator.user" })),
        common.ForbiddenException,
      );
      await assertRejects(() => listAction.handle({}, { channel: { service: "proxy" } }), common.ForbiddenException);
      assert.deepStrictEqual(repositoryStub.called, false);
    });

    it("laisse passer un compte registry, un territoire et un opérateur", async () => {
      repositoryStub.resolves([]);
      kernelInterfaceResolverStub.resolves({ uuid: OperatorsEnum.KLAXIT });
      await listAction.handle({}, asUser({ role: "registry.user" }));
      await listAction.handle({ territory_id: 1 }, asUser({ role: "territory.user", territory_id: 1 }));
      await listAction.handle({ operator_id: 4 }, asUser({ role: "operator.user", operator_id: 4 }));
      assert.deepStrictEqual(repositoryStub.callCount, 3);
    });
  });
});
