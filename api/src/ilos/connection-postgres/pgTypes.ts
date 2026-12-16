import pg from "dep:pg";

const toNumber = (value: string): number => Number(value);
const toText = (value: string): string => value;
const toUtcDate = (value: string): Date | string =>
  /^\d{4}-\d{2}-\d{2}$/.test(value) ? new Date(`${value}T00:00:00Z`) : value;

// @types/pg declares neither TypeOverrides nor the arrayParser factory.
type Parser = (value: string) => unknown;
type TypeOverrides = { setTypeParser(oid: number, parser: Parser): void; getTypeParser(oid: number): Parser };
const { TypeOverrides } = pg as unknown as { TypeOverrides: new () => TypeOverrides };
const { create } = pg.types.arrayParser as unknown as {
  create(source: string, transform: Parser): { parse(): unknown[] };
};
const arrayOf = (parse: Parser): Parser => (value) => create(value, parse).parse();

/**
 * Text decoders applied per connection (the global pg.types registry is left untouched).
 *
 * - int8 and numeric as Number (safe below 2^53, JSON-serialisable; use ::text for larger values);
 * - date as midnight UTC, whatever the process time zone;
 * - interval as text.
 *
 * `timestamp` (without time zone) is parsed by pg in the process time zone: run with TZ=UTC.
 */
export function pgTypeOverrides(): TypeOverrides {
  const types = new TypeOverrides();
  types.setTypeParser(20, toNumber); // int8
  types.setTypeParser(1016, arrayOf(toNumber)); // int8[]
  types.setTypeParser(1700, toNumber); // numeric
  types.setTypeParser(1082, toUtcDate); // date
  types.setTypeParser(1182, arrayOf(toUtcDate)); // date[]
  types.setTypeParser(1186, toText); // interval
  types.setTypeParser(1187, arrayOf(toText)); // interval[]
  return types;
}
