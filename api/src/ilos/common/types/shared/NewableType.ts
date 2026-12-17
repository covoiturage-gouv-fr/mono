// deno-lint-ignore no-explicit-any -- constructeur générique, args arbitraires
export type NewableType<T> = new (...args: any[]) => T;
