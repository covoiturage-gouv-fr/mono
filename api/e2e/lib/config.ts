import process from "node:process";

export function env(key: string, fallback?: string): string {
  const val = process.env[key];

  if (val === undefined) {
    if (fallback === undefined) {
      throw new Error(`Missing environment variable: ${key}`);
    }

    return fallback;
  }

  return val;
}
