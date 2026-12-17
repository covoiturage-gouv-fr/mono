export interface TemplateInterface<Data = unknown> {
  readonly data: Data;
}

// deno-lint-ignore no-explicit-any -- ctor param is contravariant: unknown would reject concrete template classes
export interface StaticTemplateInterface<Data = any> {
  readonly template: string;
  new (data: Data): TemplateInterface<Data>;
}
