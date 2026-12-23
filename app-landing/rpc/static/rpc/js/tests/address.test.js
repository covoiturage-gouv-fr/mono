import { test } from "node:test";
import assert from "node:assert/strict";
import { searchAddress } from "../address.js";

const respond = (body) => async () => ({ json: async () => body });

test("terme vide ou blanc : aucun appel", async () => {
  let calls = 0;
  const fetchFn = async () => (calls++, { json: async () => ({ features: [] }) });
  assert.deepEqual(await searchAddress("", fetchFn), []);
  assert.deepEqual(await searchAddress("   ", fetchFn), []);
  assert.equal(calls, 0);
});

test("URL : terme nettoyé, encodé, limit=20", async () => {
  let url;
  const fetchFn = async (u) => ((url = u), { json: async () => ({ features: [] }) });
  await searchAddress("  1 rue de l'Église & Cie  ", fetchFn);
  assert.equal(
    url,
    "https://api-adresse.data.gouv.fr/search/?q=1%20rue%20de%20l'%C3%89glise%20%26%20Cie&limit=20",
  );
});

test("renvoie les libellés dans l'ordre", async () => {
  const body = { features: [{ properties: { label: "A", x: 1 } }, { properties: { label: "B" } }] };
  assert.deepEqual(await searchAddress("rue", respond(body)), ["A", "B"]);
});

test("aucun résultat", async () => {
  assert.deepEqual(await searchAddress("zzz", respond({ features: [] })), []);
});

test("erreur réseau : liste vide", async () => {
  const fetchFn = async () => {
    throw new TypeError("network");
  };
  assert.deepEqual(await searchAddress("rue", fetchFn), []);
});

test("JSON invalide : liste vide", async () => {
  const fetchFn = async () => ({
    json: async () => {
      throw new SyntaxError("bad json");
    },
  });
  assert.deepEqual(await searchAddress("rue", fetchFn), []);
});

test("réponses mal formées : liste vide", async () => {
  for (const body of [null, {}, { features: "x" }, { features: [{}] }, { features: [{ properties: { label: 3 } }] }]) {
    assert.deepEqual(await searchAddress("rue", respond(body)), [], JSON.stringify(body));
  }
});
