import type { Id } from "../interfaces/index.ts";

export abstract class AbstractStatus {
  public carpool_id: Id;
  public relation_id: Id;
  abstract status: unknown;
  constructor(
    carpool_id: Id,
    relation_id: Id,
  ) {
    this.carpool_id = carpool_id;
    this.relation_id = relation_id;
  }
}
