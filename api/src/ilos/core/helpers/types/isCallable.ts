export function isCallable(fn: unknown): fn is CallableFunction {
  return (fn as CallableFunction).apply !== undefined;
}
