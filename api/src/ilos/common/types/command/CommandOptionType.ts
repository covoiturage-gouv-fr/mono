export type CommandOptionType = {
  signature: string;
  description: string;
  coerce?: (value: string, previous?: unknown) => unknown;
  default?: unknown;
};
