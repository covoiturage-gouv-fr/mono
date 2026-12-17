import { NotFoundException, provider } from "#/ilos/common/index.ts";
import fetcher from "#/lib/fetcher/index.ts";
import { get } from "#/lib/object/index.ts";
import { URLSearchParams } from "node:url";
import type { InseeCoderInterface, PointInterface } from "../interfaces/index.ts";

export class EtalabAPIGeoProvider implements InseeCoderInterface {
  static readonly ilos = provider();

  protected timeoutMs = 10_000;
  protected domain = "https://geo.api.gouv.fr";

  async positionToInsee(geo: PointInterface): Promise<string> {
    const { lon, lat } = geo;
    const params = new URLSearchParams({
      lon: lon.toString(),
      lat: lat.toString(),
      fields: "code",
      format: "json",
    });

    const response = await fetcher.get(
      `${this.domain}/communes?${params.toString()}`,
      { signal: AbortSignal.timeout(this.timeoutMs) },
    );
    const json: unknown = await response.json();

    if (!(json as unknown[]).length) {
      throw new NotFoundException(`Not found on Geo (${lat}, ${lon})`);
    }

    const data = Array.isArray(json) ? json.shift() : json;

    const inseeCode = get(data, "code", null);
    if (!inseeCode) {
      throw new NotFoundException(`Not found on Geo (${lat}, ${lon})`);
    }

    return inseeCode;
  }

  async inseeToPosition(insee: string): Promise<PointInterface> {
    const params = new URLSearchParams({
      code: insee,
      fields: "centre",
      format: "json",
    });
    const response = await fetcher.get(
      `${this.domain}/communes?${params.toString()}`,
      { signal: AbortSignal.timeout(this.timeoutMs) },
    );
    const json: unknown = await response.json();

    if (!(json as unknown[]).length) {
      throw new NotFoundException(`Not found on INSEE Code (${insee})`);
    }

    const data = Array.isArray(json) ? json.shift() : json;

    const [lon, lat] = get(data, "centre.coordinates", [null, null]) as [
      number | null,
      number | null,
    ];

    if (!lon || !lat) {
      throw new NotFoundException(`Not found on INSEE Code (${insee})`);
    }

    return {
      lon,
      lat,
    };
  }
}
