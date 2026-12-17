import { NotFoundException, provider } from "#/ilos/common/index.ts";
import { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { raw } from "#/lib/pg/sql.ts";
import { coarse, errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import type { InseeCoderInterface, PointInterface } from "../interfaces/index.ts";

const log = taggedLogger("[geo]");

export class LocalGeoProvider implements InseeCoderInterface {
  static readonly ilos = provider();
  static readonly inject = [PostgresConnection] as const;

  protected connection: PostgresConnection;
  protected fn = "geo.get_latest_by_point";
  protected fb = "geo.get_closest_country";
  protected fbclose = "geo.get_closest_com";

  constructor(connection: PostgresConnection) {
    this.connection = connection;
  }

  async positionToInsee(geo: PointInterface): Promise<string> {
    const { lat, lon } = geo;

    try {
      const { rows: inCom } = await this.connection.getClient().query<{ arr: string }>(sql`
        SELECT arr
        FROM ${raw(this.fn)}(${lon}::float, ${lat}::float)
        WHERE arr NOT IN ('XXXXX','99100')
      `);
      if (inCom.length > 0) {
        return inCom[0].arr;
      }

      const { rows: outFr } = await this.connection.getClient().query<{ arr: string }>(sql`
        SELECT arr
        FROM ${raw(this.fb)}(${lon}::float, ${lat}::float)
        WHERE com IS NULL
      `);
      if (outFr.length > 0) {
        return outFr[0].arr;
      }

      const { rows: closeCom } = await this.connection.getClient().query<{ arr: string }>(sql`
        SELECT arr
        FROM ${raw(this.fbclose)}(${lon}::float, ${lat}::float, 1000)
      `);
      if (closeCom.length === 0) {
        throw new NotFoundException();
      }

      return closeCom[0].arr;
    } catch (e) {
      log.error("position to insee", { provider: "local", lon: coarse(lon), lat: coarse(lat), error: errorCode(e) });
      throw e;
    }
  }
}
