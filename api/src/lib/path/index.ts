import { basename, extname, join, parse } from "@std/path/posix";

export { basename, extname, join, parse };

export function basePath(): string {
  return join(import.meta.url, "..", "..", "..");
}
