import { env_or_default } from "@/lib/env/index.ts";

const LEVELS = { NOTSET: 0, DEBUG: 10, INFO: 20, WARN: 30, ERROR: 40, CRITICAL: 50 } as const;
export type LevelName = keyof typeof LEVELS;

let threshold: number = LEVELS.INFO;

export function setupLogger(level: LevelName): void {
  if (!Object.hasOwn(LEVELS, level)) throw new Error(`no log level found for "${level}"`);
  threshold = LEVELS[level];
}

setupLogger(env_or_default("APP_LOG_LEVEL", "INFO").toUpperCase() as LevelName);

export const getPerformanceTimer = () => {
  const start = performance.now();
  return {
    stop: () => {
      return performance.now() - start;
    },
  };
};

// Même rendu que @std/log : chaîne brute, valeurs imbriquées sans échappement, stack pour les erreurs.
function asString(data: unknown, isProperty = false): string {
  if (typeof data === "string") return isProperty ? `"${data}"` : data;
  if (data instanceof Error) return data.stack!;
  if (data !== null && typeof data === "object") {
    return `{${Object.entries(data).map(([k, v]) => `"${k}":${asString(v, true)}`).join(",")}}`;
  }
  if (typeof data === "function") return "undefined";
  return String(data);
}

function write<T>(level: LevelName, msg: T | (() => T), args: unknown[]): T | undefined {
  const fn = typeof msg === "function";
  if (threshold > LEVELS[level]) return fn ? undefined : msg as T;

  const result = fn ? (msg as () => T)() : msg as T;
  console.log(JSON.stringify({
    level,
    datetime: Date.now(),
    message: asString(result),
    args: args.length > 1 ? args : args[0],
  }));
  return result;
}

const at = (level: LevelName) => <T>(msg: T | (() => T), ...args: unknown[]) => write(level, msg, args);

const debug = at("DEBUG");

export const logger = {
  debug,
  error: at("ERROR"),
  info: at("INFO"),
  warn: at("WARN"),
  log: debug,
};
