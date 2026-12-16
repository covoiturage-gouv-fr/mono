import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";

/** SHA-256 (hex) of a file, failing if its length differs from the expected size. */
export async function sha256File(filepath: string, expectedSize: number): Promise<string> {
  const hash = createHash("sha256");
  let size = 0;
  for await (const chunk of createReadStream(filepath)) {
    hash.update(chunk);
    size += chunk.length;
  }
  if (size !== expectedSize) {
    throw new Error(`File changed while preparing the upload (${expectedSize} bytes expected, ${size} read)`);
  }
  return hash.digest("hex");
}
