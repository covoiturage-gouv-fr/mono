import assert from "node:assert/strict";
import { it } from "node:test";
import { assertRejects } from "@/lib/test/assert.ts";

import { Extensions } from "@/ilos/core/index.ts";
import { env } from "@/lib/env/index.ts";
import * as dataSource from "../config/dataSource.ts";
import { CompanyDataSourceProvider } from "./CompanyDataSourceProvider.ts";

it("should fetch from data source with a siret id", async () => {
  if (
    env("APP_INSEE_API_KEY") === undefined ||
    env("APP_INSEE_API_KEY") === ""
  ) {
    console.error("⚠️ - APP_INSEE_API_KEY is not set");
    assert(true);
    return;
  }
  const provider: CompanyDataSourceProvider = new CompanyDataSourceProvider(
    new Extensions.ConfigStore({
      dataSource,
    }),
  );
  const data = await provider.find("12000101100010");

  assert.deepStrictEqual(data.siret, "12000101100010");
  assert.deepStrictEqual(data.siren, "120001011");
  assert.deepStrictEqual(data.nic, "00010");
  assert.deepStrictEqual(data.legal_name, "SECRETARIAT GENERAL DU GOUVERNEMENT");
  assert.deepStrictEqual(data.company_naf_code, "8411Z");
  assert.deepStrictEqual(data.establishment_naf_code, "8411Z");
  assert.deepStrictEqual(data.legal_nature_code, "7120");
  // assertEquals(data.legal_nature_label, 'SECRETARIAT GENERAL DU GOUVERNEMENT');
  assert.deepStrictEqual(data.intra_vat, "FR58120001011");
  assert.deepStrictEqual(data.address, "57 RUE DE VARENNE 75007 PARIS");
  // assertEquals(data.lon, 2.320884);
  // assertEquals(data.lat, 48.854634);
  assert.deepStrictEqual(data.headquarter, true);
  assert(data.updated_at instanceof Date);
});

it("should fail with a wrong siret id", async () => {
  if (
    env("APP_INSEE_API_KEY") === undefined ||
    env("APP_INSEE_API_KEY") === ""
  ) {
    console.error("⚠️ - APP_INSEE_API_KEY is not set");
    assert(true);
    return;
  }

  const provider: CompanyDataSourceProvider = new CompanyDataSourceProvider(
    new Extensions.ConfigStore({
      dataSource,
    }),
  );
  await assertRejects(async () => provider.find("this_is_not_a_siret"));
});
