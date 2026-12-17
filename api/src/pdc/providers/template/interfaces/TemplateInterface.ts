export interface TemplateInterface<Data = unknown> {
  readonly data: Data;
}

// deno-lint-ignore no-explicit-any -- le paramètre du constructeur est contravariant : unknown rejetterait les classes de modèle concrètes
export interface StaticTemplateInterface<Data = any> {
  readonly template: string;
  new (data: Data): TemplateInterface<Data>;
}
