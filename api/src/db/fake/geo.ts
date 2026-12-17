import { readFileSync } from "node:fs";
import type { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql from "#/lib/pg/sql.ts";

export const FAKE_GEO_YEAR = 2026;
// au-delà, la base a reçu un vrai import geo-import : on n'y ajoute rien
const REAL_GEO_THRESHOLD = 1_000;
const ID_OFFSET = 1_000_000;
// SIREN d'Île-de-France Mobilités : celui du jeu de test (2021) puis l'actuel, attendu par les campagnes 2026
const IDF_AOM_SEED = "217500016";
const IDF_AOM_CURRENT = "287500078";

// ordre des colonnes de geo.perimeters, comme db/seeds/geo.csv
const COLUMNS = [
  "id",
  "year",
  "centroid",
  "geom",
  "geom_simple",
  "l_arr",
  "arr",
  "l_com",
  "com",
  "l_epci",
  "epci",
  "l_dep",
  "dep",
  "l_reg",
  "reg",
  "l_country",
  "country",
  "l_aom",
  "aom",
  "l_reseau",
  "reseau",
  "pop",
  "surface",
];

export type GeoRow = { [column: string]: string | number | null; id: number; year: number };

export function readSeedGeo(): string {
  return readFileSync(new URL("../seeds/geo.csv", import.meta.url), "utf8");
}

/** Communes du jeu de test, recopiées dans le millésime fictif */
export function fakeGeoRows(csv: string): GeoRow[] {
  return csv.split("\n").filter((line) => line.trim()).map((line) => {
    const values = line.split(",");
    if (values.length !== COLUMNS.length) {
      throw new Error(`Ligne géographique à ${values.length} colonnes, 23 colonnes attendues`);
    }
    const row: Record<string, string | null> = Object.fromEntries(
      COLUMNS.map((c, i) => [c, values[i] === "" ? null : values[i]]),
    );
    if (row.aom === IDF_AOM_SEED) row.aom = IDF_AOM_CURRENT;
    return { ...row, id: Number(row.id) + ID_OFFSET, year: FAKE_GEO_YEAR };
  });
}

/** Charge les communes fictives si la base n'a pas de vraie géographie, sans recréer celles déjà présentes */
export async function ensureFakeGeo(connection: PostgresConnection): Promise<{ inserted: number }> {
  const client = connection.getClient();
  const { rows: [{ count }] } = await client.query<{ count: number }>(sql`
    SELECT count(*)::int AS count FROM geo.perimeters
  `);
  if (count > REAL_GEO_THRESHOLD) return { inserted: 0 };

  const { rowCount } = await client.query(sql`
    INSERT INTO geo.perimeters
    SELECT r.* FROM jsonb_populate_recordset(null::geo.perimeters, ${
    JSON.stringify(fakeGeoRows(readSeedGeo()))
  }::jsonb) r
    WHERE NOT EXISTS (SELECT 1 FROM geo.perimeters p WHERE p.arr = r.arr AND p.year = r.year)
    ON CONFLICT (id) DO NOTHING
  `);
  await client.query(sql`SELECT geo.refresh_territory_search()`);
  return { inserted: rowCount ?? 0 };
}
