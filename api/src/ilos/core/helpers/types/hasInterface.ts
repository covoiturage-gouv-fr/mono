export function hasInterface<T>(
  object: unknown,
  discriminator: string,
): object is T {
  return discriminator in (object as object);
}
