import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import type { Timezone } from "../../../../providers/validator/index.ts";
import { PolicyStatusEnum } from "../../contracts/common/interfaces/PolicyInterface.ts";
import type {
  CarpoolInterface,
  MetadataStoreInterface,
  PolicyHandlerInterface,
  PolicyHandlerParamsInterface,
  PolicyHandlerStaticInterface,
  PolicyInterface,
  SerializedIncentiveInterface,
  SerializedPolicyInterface,
  StatefulIncentiveInterface,
  StatelessContextInterface,
  StatelessIncentiveInterface,
  TerritorySelectorsInterface,
} from "../../interfaces/index.ts";
import { NotEligibleTargetException } from "../exceptions/NotEligibleTargetException.ts";
import { UnknownHandlerException } from "../exceptions/UnknownHandlerException.ts";
import { UnknownTerritoryException } from "../exceptions/UnknownTerritoryException.ts";
import { findVersionAt } from "#/pdc/services/territory/helpers/perimeters.ts";
import type { TerritoryPerimeterInterface } from "#/pdc/services/territory/contracts/common/interfaces/TerritoryPerimeterInterface.ts";
import { isSelected } from "../helpers/index.ts";
import { policies } from "../policies/index.ts";
import { StatefulContext, StatelessContext } from "./Context.ts";

const log = taggedLogger("[campaign]");

export class Policy implements PolicyInterface {
  public _id: number;
  public territory_id: number;
  public territory_selector: TerritorySelectorsInterface;
  public name: string;
  public start_date: Date;
  public end_date: Date;
  public tz: Timezone;
  public handler: PolicyHandlerInterface;
  public status: PolicyStatusEnum;
  public incentive_sum: number;
  public descriptive_sheet_url?: string;
  public perimeters?: TerritoryPerimeterInterface[];
  private perimeterArr = new Map<number, Set<string>>();

  constructor(
    _id: number,
    territory_id: number,
    territory_selector: TerritorySelectorsInterface,
    name: string,
    start_date: Date,
    end_date: Date,
    tz: Timezone,
    handler: PolicyHandlerInterface,
    status: PolicyStatusEnum,
    incentive_sum: number,
    descriptive_sheet_url?: string,
    perimeters?: TerritoryPerimeterInterface[],
  ) {
    this._id = _id;
    this.territory_id = territory_id;
    this.territory_selector = territory_selector;
    this.name = name;
    this.start_date = start_date;
    this.end_date = end_date;
    this.tz = tz;
    this.handler = handler;
    this.status = status;
    this.incentive_sum = incentive_sum;
    this.descriptive_sheet_url = descriptive_sheet_url;
    this.perimeters = perimeters;
  }

  static async import(data: SerializedPolicyInterface): Promise<Policy> {
    const ctor = policies.get(data.handler);
    if (!ctor) {
      throw new UnknownHandlerException();
    }

    const hler = new ctor(data.max_amount);
    await hler.load();

    const pcy = new Policy(
      data._id,
      data.territory_id,
      data.territory_selector,
      data.name,
      data.start_date,
      data.end_date,
      data.tz,
      hler,
      data.status,
      data.incentive_sum,
      data.descriptive_sheet_url,
      data.perimeters,
    );

    return pcy;
  }

  export(): SerializedPolicyInterface {
    return {
      _id: this._id,
      territory_id: this.territory_id,
      territory_selector: this.territory_selector,
      name: this.name,
      descriptive_sheet_url: this.descriptive_sheet_url,
      start_date: this.start_date,
      end_date: this.end_date,
      tz: this.tz,
      status: this.status,
      incentive_sum: this.incentive_sum,
      handler: (this.handler.constructor as PolicyHandlerStaticInterface).id,
      max_amount: this.handler.max_amount!,
      perimeters: this.perimeters,
    };
  }

  async processStateless(
    carpool: CarpoolInterface,
    onReject?: (reason: string) => void,
  ): Promise<StatelessIncentiveInterface> {
    const context: StatelessContextInterface = StatelessContext.fromCarpool(
      this._id,
      carpool,
      this.tz,
    );
    context.policy_territory_selector = this.territory_selector;
    if (this.guard(carpool)) {
      // an end without territory (e.g. obsolete INSEE code) cannot be checked against exclusion rules
      if (!carpool.start || !carpool.end) {
        throw new UnknownTerritoryException();
      }
      try {
        this.handler.processStateless(context);
      } catch (e) {
        if (e instanceof NotEligibleTargetException) {
          onReject?.(e.message);
          context.incentive.set(0);
          return context.incentive;
        }
        throw e;
      }
    } else {
      onReject?.("out of policy dates or perimeter");
    }
    return context.incentive;
  }

  async processStateful(
    store: MetadataStoreInterface,
    incentive: SerializedIncentiveInterface,
  ): Promise<StatefulIncentiveInterface> {
    try {
      const context = await StatefulContext.fromIncentive(store, incentive);
      if (context.meta.isEmpty() || context.incentive.get() === 0) {
        return context.incentive;
      }
      this.handler.processStateful(context);
      await store.save(context.meta);
      return context.incentive;
    } catch (e) {
      log.error("process stateful failed", { incentive_id: incentive._id, error: errorCode(e) });
      throw e;
    }
  }

  protected guard(carpool: CarpoolInterface): boolean {
    if (carpool.datetime < this.start_date) {
      return false;
    }

    if (carpool.datetime > this.end_date) {
      return false;
    }

    const version = findVersionAt(this.perimeters ?? [], carpool.datetime);
    if (version) {
      const arr = this.arrOf(version);
      return arr.has(carpool.start?.arr ?? "") || arr.has(carpool.end?.arr ?? "");
    }

    if (
      !this.territory_selector ||
      Object.keys(this.territory_selector).length <= 0
    ) {
      // a territory defined by versions only has no perimeter outside of them
      return !this.perimeters?.length;
    }

    if (
      !isSelected(carpool.start, this.territory_selector) &&
      !isSelected(carpool.end, this.territory_selector)
    ) {
      return false;
    }

    return true;
  }

  params(): PolicyHandlerParamsInterface {
    return this.handler.params();
  }

  private arrOf(version: TerritoryPerimeterInterface): Set<string> {
    let arr = this.perimeterArr.get(version.version);
    if (!arr) {
      arr = new Set(version.arr);
      this.perimeterArr.set(version.version, arr);
    }
    return arr;
  }
}
