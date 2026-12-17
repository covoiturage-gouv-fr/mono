import assert from "node:assert/strict";
import { describe, it } from "node:test";
import bcrypt from "bcryptjs";
import * as crypto from "#/lib/crypto/index.ts";

const { bcrypt_hash } = crypto;
const bcrypt_compare = (plain: string, hash: string) => bcrypt.compare(plain, hash);

// Hashes produced by the previous implementation (deno.land/x/bcrypt, cost 10)
const LEGACY_HASHES: [string, string][] = [
  ["correct horse battery staple", "$2a$10$Pze6gix9hj35Zovq/qFbI.EXiyk0/Raj/.LkQeWgEeEN44hoBlJ8u"],
  ["pässwörd-é€", "$2a$10$SFiVPG91eRO4hYN7NiihyuV5iD6JpNMSPa1lDBWDAqyNVR5TpAZiq"],
  ["", "$2a$10$j.IlHJtxDupg3VGbXTjo6.47QaKQ9rpQ0yoeT4e1vFK4tc7SJj8VK"],
];

// crypt_blowfish reference vector, same digest under each accepted prefix
const REFERENCE = "CCCCCCCCCCCCCCCCCCCCC.E5YPO9kmyuRGyh0XouQYb4YMJKvyOeW";

describe("crypto:bcrypt", () => {
  it("n'expose que bcrypt_hash (la comparaison n'a aucun usage en production)", () => {
    assert.deepStrictEqual("bcrypt_compare" in crypto, false);
  });

  it("hash puis compare", async () => {
    const hash = await bcrypt_hash("secret");
    assert.deepStrictEqual(await bcrypt_compare("secret", hash), true);
    assert.deepStrictEqual(await bcrypt_compare("Secret", hash), false);
  });

  it("deux hashs du même mot de passe diffèrent (sel aléatoire)", async () => {
    assert.deepStrictEqual((await bcrypt_hash("secret")) !== (await bcrypt_hash("secret")), true);
  });

  it("émet un hash de coût 10 par défaut", async () => {
    assert.match(await bcrypt_hash("secret"), /^\$2[ab]\$10\$[./A-Za-z0-9]{53}$/);
  });

  it("respecte le coût demandé", async () => {
    assert.match(await bcrypt_hash("secret", 4), /^\$2[ab]\$04\$/);
  });

  for (const [plain, hash] of LEGACY_HASHES) {
    it(`valide un hash historique (${plain.length} car.)`, async () => {
      assert.deepStrictEqual(await bcrypt_compare(plain, hash), true);
      assert.deepStrictEqual(await bcrypt_compare(plain + "x", hash), false);
    });
  }

  for (const prefix of ["2a", "2b", "2y"]) {
    it(`valide le vecteur de référence en $${prefix}$`, async () => {
      const hash = `$${prefix}$05$${REFERENCE}`;
      assert.deepStrictEqual(await bcrypt_compare("U*U", hash), true);
      assert.deepStrictEqual(await bcrypt_compare("U*V", hash), false);
    });
  }

  it("tronque à 72 octets", async () => {
    const hash = await bcrypt_hash("a".repeat(72) + "XYZ", 4);
    assert.deepStrictEqual(await bcrypt_compare("a".repeat(72), hash), true);
    assert.deepStrictEqual(await bcrypt_compare("a".repeat(71), hash), false);
  });

  it("un secret de 64 caractères (DexClient) reste sous la limite", async () => {
    const secret = "A".repeat(63) + "B";
    const hash = await bcrypt_hash(secret, 4);
    assert.deepStrictEqual(await bcrypt_compare(secret, hash), true);
    assert.deepStrictEqual(await bcrypt_compare("A".repeat(64), hash), false);
  });
});
