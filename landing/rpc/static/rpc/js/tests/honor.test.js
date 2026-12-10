import { test } from "node:test";
import assert from "node:assert/strict";
import { sendHonor } from "../honor.js";

const spy = () => {
  const calls = [];
  const fetchFn = (...args) => (calls.push(args), Promise.resolve());
  return { calls, fetchFn };
};

test("URL d'API vide ou absente : aucune requête", () => {
  for (const apiUrl of ["", undefined, "   "]) {
    const { calls, fetchFn } = spy();
    sendHonor(apiUrl, "public", "", fetchFn);
    assert.equal(calls.length, 0, String(apiUrl));
  }
});

test("POST {url}/honor avec le seul type et l'employeur", () => {
  const { calls, fetchFn } = spy();
  sendHonor("https://api.example.test/", "limited", "ACME", fetchFn);
  const [url, init] = calls[0];
  assert.equal(url, "https://api.example.test/honor");
  assert.equal(init.method, "POST");
  assert.deepEqual(JSON.parse(init.body), { type: "limited", employer: "ACME" });
});

test("un échec réseau est ignoré", async () => {
  const fetchFn = () => Promise.reject(new TypeError("network"));
  sendHonor("https://api.example.test", "public", "", fetchFn);
  await new Promise((resolve) => setTimeout(resolve, 0));
});
