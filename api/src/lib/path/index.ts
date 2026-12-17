import { posix } from "node:path";
import { fileURLToPath } from "node:url";

const { basename, extname, join, parse } = posix;

export { basename, extname, join, parse };

export function basePath(): string {
  return join(fileURLToPath(import.meta.url), "..", "..", "..");
}
