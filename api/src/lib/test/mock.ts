import { mock } from "node:test";

export interface Stub {
  // deno-lint-ignore no-explicit-any -- args des appels, typés par les tests
  readonly calls: { args: any[]; returned: unknown }[];
  readonly restored: boolean;
  restore(): void;
  [Symbol.dispose](): void;
}

// @std/testing/mock `stub` API on node:test: no call-through when no implementation, `using` support.
export function stub<T extends object, K extends keyof T>(
  target: T,
  property: K,
  // deno-lint-ignore no-explicit-any -- implémentation de stub, args arbitraires
  implementation: (...args: any[]) => unknown = () => undefined,
): Stub {
  const method = mock.method(
    target as Record<string, (...args: never[]) => unknown>,
    property as string,
    implementation,
  );
  let restored = false;
  const restore = () => {
    if (restored) return;
    restored = true;
    method.mock.restore();
  };
  return {
    get calls() {
      return method.mock.calls.map((call) => ({ args: call.arguments, returned: call.result }));
    },
    get restored() {
      return restored;
    },
    restore,
    [Symbol.dispose]: restore,
  };
}
