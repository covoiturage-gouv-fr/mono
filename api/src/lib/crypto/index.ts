import { exists } from "@/lib/file/index.ts";
import { compare, genSalt, hash } from "dep:bcrypt";
import { Buffer } from "node:buffer";
import { createHash as nodeCreateHash, createPrivateKey, sign } from "node:crypto";
import { createReadStream } from "node:fs";

// // This is a workaround to keep the bcrypt worker in the bundle
// // otherwise it will not be cached by Deno.
import * as _bcrypt_worker from "dep:bcrypt-worker";
function _force_keep_bcrypt_worker() {
  return _bcrypt_worker;
}

export async function bcrypt_hash(plaintext: string, round: number = 10): Promise<string> {
  const salt = await genSalt(round);
  return await hash(plaintext, salt);
}

export async function bcrypt_compare(plaintext: string, hash: string): Promise<boolean> {
  return await compare(plaintext, hash);
}

export async function createSignatory(privateKeyPem: string): Promise<(message: string) => Promise<string>> {
  const key = createPrivateKey(String(privateKeyPem).trim());
  if (key.asymmetricKeyType !== "rsa") throw new Error("RSA private key expected");

  return async (message: string) => sign("sha512", Buffer.from(message), key).toString("base64");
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
