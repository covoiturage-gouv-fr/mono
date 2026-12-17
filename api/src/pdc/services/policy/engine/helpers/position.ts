import type {
  StatelessContextInterface,
  StatelessRuleHelper,
  TerritoryCodeInterface,
  TerritorySelectorsInterface,
} from "../../interfaces/index.ts";

export function inList(
  selectors: TerritorySelectorsInterface,
  territory: TerritoryCodeInterface,
): boolean {
  if (!territory || !selectors || Object.keys(selectors).length === 0) {
    return false;
  }
  for (const selector of Object.keys(selectors)) {
    const list = selectors[selector as keyof TerritorySelectorsInterface] || [];
    const territoryCode = territory[selector as keyof TerritoryCodeInterface] || [];
    if (list.indexOf(territoryCode as string) > -1) {
      return true;
    }
  }
  return false;
}

export const startsAndEndsAt = (
  ctx: StatelessContextInterface,
  selector: TerritorySelectorsInterface,
): boolean => {
  return startsAt(ctx, selector) && endsAt(ctx, selector);
};

export const startsOrEndsAt = (
  ctx: StatelessContextInterface,
  selector: TerritorySelectorsInterface,
): boolean => {
  return startsAt(ctx, selector) || endsAt(ctx, selector);
};

export const startsAt: StatelessRuleHelper<TerritorySelectorsInterface> = (
  ctx: StatelessContextInterface,
  selector: TerritorySelectorsInterface,
): boolean => {
  if (!inList(selector, ctx.carpool.start)) {
    return false;
  }
  return true;
};

export const endsAt: StatelessRuleHelper<TerritorySelectorsInterface> = (
  ctx: StatelessContextInterface,
  selector: TerritorySelectorsInterface,
): boolean => {
  if (!inList(selector, ctx.carpool.end)) {
    return false;
  }
  return true;
};
