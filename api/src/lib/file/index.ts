import { env_or_default } from "#/lib/env/index.ts";
import { chmodSync, createReadStream, type Stats, writeFileSync } from "node:fs";
import { chmod, readFile as fsReadFile, stat as fsStat, unlink, writeFile } from "node:fs/promises";

/**
 * Create a new temporary directory if it doesn't exist yet.
 * Otherwise, return the existing one from the tmpDir variable.
 */
export function getTmpDir(): string {
  return env_or_default(
    [
      "TMPDIR",
      "TMP",
      "TEMP",
    ],
    "/tmp",
  );
}

const isNotFound = (error: unknown): boolean => (error as NodeJS.ErrnoException)?.code === "ENOENT";

export type WriteFileOptions = { mode?: number; append?: boolean };

export async function read(filepath: string): Promise<{ readable: ReadableStream<Uint8Array> }> {
  if (!await exists(filepath)) {
    throw new Error(`File not found: ${filepath}`);
  }

  return { readable: ReadableStream.from<Uint8Array>(createReadStream(filepath)) };
}

export function stat(filepath: string): Promise<Stats> {
  return fsStat(filepath);
}

export async function exists(filepath: string): Promise<boolean> {
  try {
    await stat(filepath);
    return true;
  } catch (error) {
    if (isNotFound(error)) {
      return false;
    }
    throw error;
  }
}

export function readFile(filepath: string) {
  return fsReadFile(filepath);
}

export function readTextFile(filepath: string): Promise<string> {
  return fsReadFile(filepath, "utf8");
}

export function writeSync(filepath: string, data: string, options: WriteFileOptions = {}): void {
  writeFileSync(filepath, data, { mode: options.mode, flag: options.append ? "a" : "w" });
  // `mode` only applies on creation with Node: enforce it on existing files too
  if (options.mode !== undefined) chmodSync(filepath, options.mode);
}

export async function write(filepath: string, data: string, options: WriteFileOptions = {}): Promise<void> {
  await writeFile(filepath, data, { mode: options.mode, flag: options.append ? "a" : "w" });
  if (options.mode !== undefined) await chmod(filepath, options.mode);
}

export async function remove(filepath: string): Promise<void> {
  try {
    await unlink(filepath);
  } catch (error) {
    if (!isNotFound(error)) {
      throw new Error(`Failed to remove file ${filepath}: ${(error as Error).message}`);
    }
    // File doesn't exist, which is fine for a remove operation
  }
}
