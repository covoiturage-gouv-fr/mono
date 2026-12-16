import process from "node:process";

import { createInterface } from "node:readline/promises";

export const args = (): string[] => {
  return process.argv.slice(2);
};

/** y/N prompt: only "y" or "Y" confirms, anything else (or no answer) is no. */
export async function confirm(
  question: string,
  { input = process.stdin, output = process.stdout }: {
    input?: NodeJS.ReadableStream;
    output?: NodeJS.WritableStream;
  } = {},
): Promise<boolean> {
  const rl = createInterface({ input, output });
  const closed = new Promise<string>((resolve) => rl.once("close", () => resolve("")));
  try {
    return (await Promise.race([rl.question(`${question} [y/N] `), closed])).trim().toLowerCase() === "y";
  } catch {
    return false;
  } finally {
    rl.close();
  }
}
