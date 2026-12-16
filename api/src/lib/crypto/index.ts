import { exists } from "@/lib/file/index.ts";
import bcrypt from "dep:bcrypt";
import { createHash as nodeCreateHash } from "node:crypto";
import { createReadStream } from "node:fs";

export async function bcrypt_hash(plaintext: string, round: number = 10): Promise<string> {
  return await bcrypt.hash(plaintext, await bcrypt.genSalt(round));
}

export async function bcrypt_compare(plaintext: string, hash: string): Promise<boolean> {
  return await bcrypt.compare(plaintext, hash);
}

/**
 * Create a hash from a string
 *
 * ```ts
 * const hash = await createHash("Hello World");
 * ```
 *
 * @param message
 * @returns
 */
export async function createHash(message: string): Promise<string> {
  const msgUint8 = new TextEncoder().encode(message);
  const hashBuffer = await crypto.subtle.digest("SHA-256", msgUint8);
  const hashArray = Array.from(new Uint8Array(hashBuffer));
  const hashHex = hashArray.map((byte) => byte.toString(16).padStart(2, "0")).join("");
  return hashHex;
}

type DigestAlgorithm = "SHA-1" | "SHA-256" | "SHA-512";

export async function sha256sum(source: string | ReadableStream<Uint8Array>): Promise<string> {
  return shaSum(source, "SHA-256");
}

export async function sha1sum(source: string | ReadableStream<Uint8Array>): Promise<string> {
  return shaSum(source, "SHA-1");
}

export async function shaSum(
  source: string | ReadableStream<Uint8Array>,
  alg: DigestAlgorithm = "SHA-256",
): Promise<string> {
  let stream: AsyncIterable<Uint8Array>;
  if (source instanceof ReadableStream) {
    stream = source;
  } else {
    if (!await exists(source)) {
      throw new Error(`File not found: ${source}`);
    }
    stream = createReadStream(source);
  }

  const hasher = nodeCreateHash(alg.replace("-", "").toLowerCase());
  for await (const chunk of stream) hasher.update(chunk);
  return hasher.digest("hex");
}
