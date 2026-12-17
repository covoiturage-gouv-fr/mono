// deno-lint-ignore no-explicit-any -- fabrique générique, args arbitraires
export type FactoryType<T> = (...args: any[]) => ((...args: any[]) => T) | T;
