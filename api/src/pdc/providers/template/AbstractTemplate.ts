import type { TemplateInterface } from "./interfaces/index.ts";

export abstract class AbstractTemplate<Data = unknown> implements TemplateInterface<Data> {
  static readonly template: string;

  public readonly data: Data;
  constructor(data: Data) {
    this.data = data;
  }
}
