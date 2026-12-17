import assert from "node:assert/strict";

type ErrorClass<E extends Error> = abstract new (...args: never[]) => E;
type Loose = Record<PropertyKey, unknown>;

function checkError<E extends Error>(
  error: unknown,
  ErrorClass: ErrorClass<E> | undefined,
  msgIncludes: string | undefined,
  msg: string | undefined,
): E {
  const suffix = msg ? `: ${msg}` : ".";
  if (ErrorClass) {
    if (!(error instanceof Error)) assert.fail(`A non-Error object was thrown or rejected${suffix}`);
    if (!(error instanceof ErrorClass)) {
      assert.fail(
        `Expected error to be instance of "${ErrorClass.name}", but was "${error.constructor?.name}"${suffix}`,
      );
    }
  }
  if (msgIncludes !== undefined) {
    const message = (error as Error | undefined)?.message ?? String(error);
    if (!message.includes(msgIncludes)) {
      assert.fail(`Expected error message to include "${msgIncludes}", but got "${message}"${suffix}`);
    }
  }
  return error as E;
}

// Same overloads as @std/assert: a string 2nd argument is the failure message.
function parseArgs<E extends Error>(
  a?: ErrorClass<E> | string,
  b?: string,
  c?: string,
): [ErrorClass<E> | undefined, string | undefined, string | undefined] {
  return typeof a === "string" ? [undefined, undefined, a] : [a, b, c];
}

export async function assertRejects<E extends Error = Error>(
  fn: () => PromiseLike<unknown>,
  ErrorClass?: ErrorClass<E> | string,
  msgIncludes?: string,
  msg?: string,
): Promise<E> {
  const [Class, includes, message] = parseArgs(ErrorClass, msgIncludes, msg);
  const suffix = message ? `: ${message}` : ".";
  let pending: PromiseLike<unknown>;
  try {
    pending = fn();
  } catch {
    assert.fail(`Function throws when expected to reject${suffix}`);
  }
  try {
    await pending;
  } catch (error) {
    return checkError(error, Class, includes, message);
  }
  assert.fail(`Expected function to reject${suffix}`);
}

export function assertThrows<E extends Error = Error>(
  fn: () => unknown,
  ErrorClass?: ErrorClass<E> | string,
  msgIncludes?: string,
  msg?: string,
): E {
  const [Class, includes, message] = parseArgs(ErrorClass, msgIncludes, msg);
  try {
    fn();
  } catch (error) {
    return checkError(error, Class, includes, message);
  }
  assert.fail(`Expected function to throw${message ? `: ${message}` : "."}`);
}

export function assertStringIncludes(actual: string, expected: string, msg?: string): void {
  assert.ok(actual.includes(expected), msg ?? `Expected "${actual}" to contain "${expected}".`);
}

export function assertInstanceOf<T extends abstract new (...args: never[]) => unknown>(
  actual: unknown,
  expected: T,
  msg?: string,
): asserts actual is InstanceType<T> {
  assert.ok(
    actual instanceof expected,
    msg ?? `Expected object to be an instance of "${expected.name}", got "${(actual as object)?.constructor?.name}".`,
  );
}

// Keeps only the keys of `actual` named in `expected` (recursively), then compares strictly.
// Arrays are truncated to the expected length, as @std/assert does.
export function assertObjectMatch(
  actual: object,
  expected: object,
  msg?: string,
): void {
  const filtered = project(actual as Loose, expected as Loose);
  // Deno's node:assert throws a TypeError when `message` is passed explicitly as undefined
  if (msg === undefined) assert.deepStrictEqual(filtered, project(expected as Loose, expected as Loose));
  else assert.deepStrictEqual(filtered, project(expected as Loose, expected as Loose), msg);
}

function isObject(value: unknown): value is Loose {
  return typeof value === "object" && value !== null;
}

function projectValue(value: unknown, subset: unknown): unknown {
  if (value instanceof RegExp || value instanceof Date) return value;
  if (Array.isArray(value) && Array.isArray(subset)) {
    return value.slice(0, subset.length).map((item, i) => projectValue(item, subset[i]));
  }
  if (!isObject(value) || !isObject(subset)) return value;
  if (value instanceof Map && subset instanceof Map) {
    return new Map([...value].filter(([k]) => subset.has(k)).map(([k, v]) => [k, projectValue(v, subset.get(k))]));
  }
  if (value instanceof Set && subset instanceof Set) {
    return new Set([...value].filter((v) => subset.has(v)));
  }
  return project(value, subset);
}

function project(actual: Loose, expected: Loose): Loose {
  const keysA = Reflect.ownKeys(actual);
  const keysB = Reflect.ownKeys(expected);
  const shared = keysA.filter((key) => keysB.includes(key));
  const keys = keysA.length && keysB.length && !shared.length ? keysA : shared;
  const filtered: Loose = {};
  for (const key of keys) {
    filtered[key as string] = shared.length
      ? projectValue(actual[key as string], expected[key as string])
      : actual[key as string];
  }
  return filtered;
}
