import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { describe, it } from "node:test";
import { Keyring, KeyringError, parseKeyring } from "./keyring.ts";

const K2 = randomBytes(32).toString("base64");
const K3 = randomBytes(32).toString("base64");
const rejects = (fn: () => unknown) => assert.throws(fn, KeyringError);

describe("parseKeyring : configuration", () => {
  it("sans clé : version 1 (clair)", () => {
    for (const keys of [undefined, "", "  ", "1:"]) {
      const ring = parseKeyring(keys, undefined);
      assert.equal(ring.currentVersion, 1);
      assert.deepEqual(ring.versions, [1]);
    }
  });

  it("la version 1 est implicite quand elle est omise", () => {
    const ring = parseKeyring(`2:${K2}`, "2");
    assert.deepEqual(ring.versions, [1, 2]);
    assert.equal(ring.currentVersion, 2);
  });

  it("la version d'écriture est obligatoire dès qu'une clé v2 est présente", () => {
    rejects(() => parseKeyring(`1:,2:${K2}`, undefined));
    rejects(() => parseKeyring(`2:${K2}`, " "));
    assert.equal(parseKeyring(`1:,2:${K2}`, "1").currentVersion, 1);
  });

  it("refuse une clé v1 non vide", () => rejects(() => parseKeyring(`1:${K2}`, undefined)));
  it("refuse une version en double", () => rejects(() => parseKeyring(`2:${K2},2:${K3}`, "2")));
  it("refuse une version non entière", () => {
    for (const v of ["x", "2.5", "-2", "0", "02e0", "32768", "1e1"]) rejects(() => parseKeyring(`${v}:${K2}`, "2"));
  });
  it("refuse une entrée sans deux-points ou vide", () => {
    rejects(() => parseKeyring("2", undefined));
    rejects(() => parseKeyring(`1:,,2:${K2}`, undefined));
  });
  it("refuse une clé qui ne fait pas 32 octets ou un base64 non strict", () => {
    rejects(() => parseKeyring(`2:${randomBytes(16).toString("base64")}`, "2"));
    rejects(() => parseKeyring(`2:${randomBytes(48).toString("base64")}`, "2"));
    rejects(() => parseKeyring(`2:${K2.slice(0, -1)}`, "2"));
    rejects(() => parseKeyring(`2:${K2.replace("=", "")}`, "2"));
    rejects(() => parseKeyring(`2:${K2.replace(/[+/]/g, "-")}${"-"}`, "2"));
    rejects(() => parseKeyring("2:", "2"));
  });
  it("refuse une version d'écriture absente du trousseau ou invalide", () => {
    rejects(() => parseKeyring(`1:,2:${K2}`, "3"));
    rejects(() => parseKeyring(undefined, "2"));
    rejects(() => parseKeyring(`1:,2:${K2}`, "deux"));
  });

  it("aucun message d'erreur ne contient de clé", () => {
    const cases: Array<[string, string | undefined]> = [
      [`1:${K2}`, undefined],
      [`2:${K2},2:${K3}`, "2"],
      [`2:${K2}x`, "2"],
      [`x:${K2}`, "2"],
      [`2:${K2.slice(0, -2)}`, "2"],
      [`2:${K2}`, "9"],
    ];
    for (const [keys, version] of cases) {
      try {
        parseKeyring(keys, version);
        assert.fail("doit échouer");
      } catch (e) {
        const message = (e as Error).message;
        assert.ok(!message.includes(K2) && !message.includes(K3), message);
        assert.ok(!message.includes(K2.slice(0, 8)) && !message.includes(K3.slice(0, 8)), message);
      }
    }
  });
});

describe("Keyring v1 (clair)", () => {
  const ring = parseKeyring(undefined, undefined);

  it("chiffrer et déchiffrer sont l'identité", () => {
    assert.equal(ring.encrypt("email", "a@b.fr"), "a@b.fr");
    assert.equal(ring.decrypt(1, "email", "a@b.fr"), "a@b.fr");
    assert.equal(ring.encrypt("firstname", null), null);
    assert.equal(ring.decrypt(1, "firstname", null), null);
  });

  it("l'index aveugle est l'e-mail normalisé", () => {
    assert.equal(ring.blindIndex(1, "  Jean.Dupont@Example.FR "), "jean.dupont@example.fr");
    assert.deepEqual(ring.blindIndexes("A@B.fr"), ["a@b.fr"]);
  });
});

describe("Keyring v2+", () => {
  const ring = parseKeyring(`1:,2:${K2},3:${K3}`, "2");

  it("aller-retour, IV aléatoire, format base64(iv|tag|chiffré)", () => {
    const a = ring.encrypt("email", "jean@example.fr")!;
    const b = ring.encrypt("email", "jean@example.fr")!;
    assert.notEqual(a, b);
    assert.ok(!a.includes("jean"));
    assert.equal(Buffer.from(a, "base64").length, 12 + 16 + "jean@example.fr".length);
    assert.equal(ring.decrypt(2, "email", a), "jean@example.fr");
  });

  it("gère l'unicode et la chaîne vide, et laisse passer null", () => {
    for (const v of ["", "Éloïse Œuvre 山田"]) {
      assert.equal(ring.decrypt(2, "lastname", ring.encrypt("lastname", v)), v);
    }
    assert.equal(ring.encrypt("lastname", null), null);
    assert.equal(ring.decrypt(2, "lastname", null), null);
  });

  it("refuse une charge altérée, tronquée ou non base64", () => {
    const enc = ring.encrypt("email", "jean@example.fr")!;
    const bytes = Buffer.from(enc, "base64");
    for (const i of [0, 12, 28]) {
      const copy = Buffer.from(bytes);
      copy[i] ^= 1;
      rejects(() => ring.decrypt(2, "email", copy.toString("base64")));
    }
    rejects(() => ring.decrypt(2, "email", bytes.subarray(0, 20).toString("base64")));
    rejects(() => ring.decrypt(2, "email", ""));
    rejects(() => ring.decrypt(2, "email", "%%%"));
  });

  it("lie la charge au champ et à la version (AAD)", () => {
    const enc = ring.encrypt("email", "jean@example.fr")!;
    rejects(() => ring.decrypt(2, "firstname", enc));
    rejects(() => ring.decrypt(3, "email", enc));
  });

  it("refuse une autre clé", () => {
    const other = parseKeyring(`2:${K3}`, "2");
    rejects(() => other.decrypt(2, "email", ring.encrypt("email", "jean@example.fr")!));
  });

  it("version absente : erreur claire sans valeur", () => {
    const enc = ring.encrypt("email", "jean@example.fr")!;
    const only2 = parseKeyring(`2:${K2}`, "2");
    assert.throws(
      () => only2.decrypt(3, "email", enc),
      (e: Error) => /version 3/.test(e.message) && /email/.test(e.message),
    );
    assert.throws(() => only2.decrypt(7, "email", enc), KeyringError);
  });

  it("les messages d'échec ne contiennent pas la valeur", () => {
    const enc = ring.encrypt("email", "secret@example.fr")!;
    try {
      ring.decrypt(2, "firstname", enc);
      assert.fail();
    } catch (e) {
      assert.ok(!(e as Error).message.includes("secret"));
      assert.ok(!(e as Error).message.includes(enc));
    }
  });

  it("index aveugle : déterministe, normalisé, distinct par version et de l'e-mail", () => {
    const i2 = ring.blindIndex(2, " Jean@Example.fr ");
    assert.equal(i2, ring.blindIndex(2, "jean@example.fr"));
    assert.notEqual(i2, ring.blindIndex(3, "jean@example.fr"));
    assert.notEqual(i2, ring.blindIndex(2, "autre@example.fr"));
    assert.ok(!i2.includes("jean"));
    assert.equal(ring.blindIndexes("jean@example.fr").length, 3);
    assert.ok(ring.blindIndexes("jean@example.fr").includes("jean@example.fr"));
    assert.throws(() => ring.blindIndex(9, "a@b.fr"), KeyringError);
  });

  it("sous-clés distinctes : l'index n'est pas une clé de chiffrement", () => {
    const same = ring.blindIndex(2, "x@y.fr");
    const enc = Buffer.from(ring.encrypt("email", "x@y.fr")!, "base64");
    assert.notEqual(same, enc.toString("base64"));
  });

  it("la rotation lit l'ancienne version avec le même trousseau", () => {
    const old = parseKeyring(`2:${K2}`, "2");
    const next = parseKeyring(`2:${K2},3:${K3}`, "3");
    const enc = old.encrypt("email", "jean@example.fr");
    assert.equal(next.decrypt(2, "email", enc), "jean@example.fr");
    assert.equal(next.currentVersion, 3);
  });

  it("est bien une instance de Keyring", () => assert.ok(ring instanceof Keyring));
});
