/**
 * Get the value at the given path of object.
 * If the resolved value is undefined, the defaultValue is returned in its place.
 *
 * @param obj
 * @param path
 * @param defaultValue
 * @returns
 */
export function get<TObject, TValue>(
  obj: TObject,
  path: string | string[],
  defaultValue: TValue | undefined = undefined,
): TValue | null | undefined {
  const keys = Array.isArray(path) ? path : path.split(".");
  let result: unknown = obj;

  while (keys.length) {
    const key = keys.shift()!;

    if (result === undefined) return defaultValue;
    if (result === null && keys.length) return defaultValue;
    if (key in Object(result) === false) return defaultValue;
    if (result === null && !keys.length) return null;
    result = (result as Record<string, unknown>)[key];
  }

  return result as TValue | null | undefined;
}

const FORBIDDEN_KEYS = new Set(["__proto__", "constructor", "prototype"]);

export function set<T>(obj: T, path: string | string[], value: unknown): T {
  if (Object(obj) !== obj) return obj;
  const keys = Array.isArray(path) ? [...path] : path.split(".");
  if (keys.some((k) => FORBIDDEN_KEYS.has(String(k)))) throw new Error(`forbidden path: ${keys.join(".")}`);
  const lastKey = keys.pop()!;

  let target = obj as Record<string, unknown>;
  for (const key of keys) {
    if (Object(target[key]) !== target[key]) {
      target[key] = typeof key === "number" ? [] : {};
    }
    target = target[key] as Record<string, unknown>;
  }

  target[lastKey] = value;
  return obj;
}

export function pick<T extends object, K extends keyof T>(obj: Readonly<T>, keys: readonly K[]): Pick<T, K> {
  const picked = {} as Pick<T, K>;
  for (const key of keys) {
    if (key in obj) picked[key] = obj[key];
  }
  return picked;
}

export function omit<T extends object, K extends keyof T>(obj: Readonly<T>, keys: readonly K[]): Omit<T, K> {
  const copy = { ...obj };
  for (const key of keys) delete copy[key];
  return copy;
}
