import assert from "node:assert/strict";
import { it } from "node:test";
import { InvalidParamsException } from "#/ilos/common/index.ts";
import { assertThrows } from "#/lib/test/assert.ts";
import {
  addDaysTz,
  addMinutes,
  addMonthsTz,
  castUserStringToUTC,
  differenceInHours,
  startOfMonthTz,
  subDaysTz,
  today,
  toISOString,
  toTzString,
} from "./dates.helper.ts";

function castDate(d: Parameters<typeof castUserStringToUTC>[0], tz?: Parameters<typeof castUserStringToUTC>[1]): Date {
  const result = castUserStringToUTC(d, tz);
  assert(result);
  return result;
}

function toTzStringParis(d: Date): string {
  return toTzString(d, "Europe/Paris");
}

it("marginals", () => {
  assert.deepStrictEqual(castUserStringToUTC(undefined), undefined);
  assert.deepStrictEqual(castUserStringToUTC(null), undefined);
});

it("date illisible ou hors calendrier : erreur explicite", () => {
  for (
    const d of ["kjahdkjhsad", "", "2024-02-30", "2023-02-29", "2024-13-01", "2024-1-1", "1", "2024-02-30T10:00:00Z"]
  ) {
    const e = assertThrows(() => castUserStringToUTC(d, "Europe/Paris"));
    assert(e instanceof InvalidParamsException, d);
    assert.match(e.message, /Date invalide/, d);
    assert(e.message.includes(d), d);
  }
});

it("29 février d'une année bissextile", () => {
  assert.deepStrictEqual(toISOString(castDate("2024-02-29", "Europe/Paris")), "2024-02-28T23:00:00.000Z");
});

it("full form Europe/Paris", () => {
  assert.deepStrictEqual(
    toISOString(
      castDate("2023-01-01T00:00:00+0100", "Europe/Paris"),
    ),
    "2022-12-31T23:00:00.000Z",
  );
  assert.deepStrictEqual(
    toTzStringParis(
      castDate("2023-01-01T00:00:00+0100", "Europe/Paris"),
    ),
    "2023-01-01T00:00:00+0100",
  );
});

it("full form Indian/Reunion", () => {
  assert.deepStrictEqual(
    toISOString(
      castDate("2023-01-01T00:00:00+0400", "Indian/Reunion"),
    ),
    "2022-12-31T20:00:00.000Z",
  );
  assert.deepStrictEqual(
    toTzString(
      castDate("2023-01-01T00:00:00+0400", "Indian/Reunion"),
      "Indian/Reunion",
    ),
    "2023-01-01T00:00:00+0400",
  );
});

it("short form Europe/Paris", () => {
  assert.deepStrictEqual(
    toISOString(castDate("2023-01-01", "Europe/Paris")),
    "2022-12-31T23:00:00.000Z",
  );
  assert.deepStrictEqual(
    toTzStringParis(castDate("2023-01-01", "Europe/Paris")),
    "2023-01-01T00:00:00+0100",
  );
});

it("short form Indian/Reunion", () => {
  assert.deepStrictEqual(
    toISOString(castDate("2023-01-01", "Indian/Reunion")),
    "2022-12-31T20:00:00.000Z",
  );
  assert.deepStrictEqual(
    toTzString(
      castDate("2023-01-01", "Indian/Reunion"),
      "Indian/Reunion",
    ),
    "2023-01-01T00:00:00+0400",
  );
});

it("short form Europe/Paris - add/sub days", () => {
  const start = castDate("2023-01-01", "Europe/Paris");
  assert.deepStrictEqual(toISOString(start), "2022-12-31T23:00:00.000Z");
  assert.deepStrictEqual(toTzStringParis(start), "2023-01-01T00:00:00+0100");

  assert.deepStrictEqual(toISOString(addDaysTz(start, 7)), "2023-01-07T23:00:00.000Z");
  assert.deepStrictEqual(
    toTzStringParis(addDaysTz(start, 7)),
    "2023-01-08T00:00:00+0100",
  );

  assert.deepStrictEqual(toISOString(subDaysTz(start, 7)), "2022-12-24T23:00:00.000Z");
  assert.deepStrictEqual(
    toTzStringParis(subDaysTz(start, 7)),
    "2022-12-25T00:00:00+0100",
  );
});

it("short form Europe/Paris - add months", () => {
  const start = castDate("2023-01-01", "Europe/Paris");
  assert.deepStrictEqual(toISOString(start), "2022-12-31T23:00:00.000Z");
  assert.deepStrictEqual(toTzStringParis(start), "2023-01-01T00:00:00+0100");

  assert.deepStrictEqual(toISOString(addMonthsTz(start, 5)), "2023-05-31T22:00:00.000Z");
  assert.deepStrictEqual(
    toTzStringParis(addMonthsTz(start, 5)),
    "2023-06-01T00:00:00+0200",
  );

  assert.deepStrictEqual(toISOString(addMonthsTz(start, 12)), "2023-12-31T23:00:00.000Z");
  assert.deepStrictEqual(
    toTzStringParis(addMonthsTz(start, 12)),
    "2024-01-01T00:00:00+0100",
  );
});

it("short form Europe/Paris - startOfMonth 01/01", () => {
  const start = castDate("2023-01-01", "Europe/Paris");
  assert.deepStrictEqual(toISOString(start), "2022-12-31T23:00:00.000Z");
  assert.deepStrictEqual(toTzStringParis(start), "2023-01-01T00:00:00+0100");

  assert.deepStrictEqual(toISOString(startOfMonthTz(start)), "2022-12-31T23:00:00.000Z");
  assert.deepStrictEqual(
    toTzStringParis(startOfMonthTz(start)),
    "2023-01-01T00:00:00+0100",
  );
});

it("short form Europe/Paris - startOfMonth 05/01", () => {
  const start = castDate("2023-01-05", "Europe/Paris");
  assert.deepStrictEqual(toISOString(start), "2023-01-04T23:00:00.000Z");
  assert.deepStrictEqual(toTzStringParis(start), "2023-01-05T00:00:00+0100");

  assert.deepStrictEqual(toISOString(startOfMonthTz(start)), "2022-12-31T23:00:00.000Z");
  assert.deepStrictEqual(
    toTzStringParis(startOfMonthTz(start)),
    "2023-01-01T00:00:00+0100",
  );
});

it("differenceInHours returns fractional hours", () => {
  const created_at = new Date("2024-10-24 06:37:09");
  const start_datetime = new Date("2024-10-23 05:00:47");
  assert.deepStrictEqual(differenceInHours(created_at, start_datetime), 25.60611111111111);
});

it("addMinutes adds positive minutes", () => {
  const d = new Date("2024-01-01T12:00:00Z");
  assert.deepStrictEqual(addMinutes(d, 30).toISOString(), "2024-01-01T12:30:00.000Z");
});

it("addMinutes subtracts with negative minutes", () => {
  const d = new Date("2024-01-01T12:00:00Z");
  assert.deepStrictEqual(addMinutes(d, -30).toISOString(), "2024-01-01T11:30:00.000Z");
});

it("short form Europe/Paris - next startOfMonth 05/01", () => {
  const start = castDate("2023-01-05", "Europe/Paris");
  assert.deepStrictEqual(toISOString(start), "2023-01-04T23:00:00.000Z");
  assert.deepStrictEqual(toTzStringParis(start), "2023-01-05T00:00:00+0100");

  assert.deepStrictEqual(
    toISOString(addMonthsTz(startOfMonthTz(start), 1)),
    "2023-01-31T23:00:00.000Z",
  );
  assert.deepStrictEqual(
    toTzStringParis(addMonthsTz(startOfMonthTz(start), 1)),
    "2023-02-01T00:00:00+0100",
  );
});

it("today with an injected clock: midnight in tz of that instant's UTC date", () => {
  const now = new Date("2026-12-12T10:00:00Z");
  assert.deepStrictEqual(today("Europe/Paris", now).toISOString(), "2026-12-11T23:00:00.000Z");
  assert.deepStrictEqual(today("UTC", now).toISOString(), "2026-12-12T00:00:00.000Z");
});
