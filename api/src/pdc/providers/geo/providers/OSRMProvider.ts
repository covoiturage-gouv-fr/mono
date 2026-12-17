import { provider } from "#/ilos/common/index.ts";
import { env_or_fail } from "#/lib/env/index.ts";
import fetcher from "#/lib/fetcher/index.ts";
import { coarse, errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { get } from "#/lib/object/index.ts";
import type { PointInterface, RouteMeta, RouteMetaProviderInterface } from "../interfaces/index.ts";

const log = taggedLogger("[geo]");

export class OSRMProvider implements RouteMetaProviderInterface {
  static readonly ilos = provider();

  protected timeoutMs = 10_000;

  // Requires port-forwarding: just forward osrm in the infra repository
  protected domain = env_or_fail(
    "OSRM_URL",
    "http://localhost:5000",
  );

  async getRouteMeta(
    start: PointInterface,
    end: PointInterface,
  ): Promise<RouteMeta> {
    try {
      const query = `${start.lon},${start.lat};${end.lon},${end.lat}`;

      const response = await fetcher.get(
        `${this.domain}/route/v1/driving/${encodeURIComponent(query)}`,
        { signal: AbortSignal.timeout(this.timeoutMs) },
      );
      const data = await response.json();
      const distance = get(data, "routes.0.distance", null) as
        | number
        | null;
      const duration = get(data, "routes.0.duration", null) as
        | number
        | null;

      if (distance === null || duration === null) {
        throw new Error(
          `Unable to load route meta data for (${start.lon};${start.lat}) -> (${end.lon};${end.lat}) on ${this.domain}`,
        );
      }

      return { distance, duration };
    } catch (e) {
      log.error("route meta", {
        provider: "osrm",
        start_lon: coarse(start.lon),
        start_lat: coarse(start.lat),
        end_lon: coarse(end.lon),
        end_lat: coarse(end.lat),
        error: errorCode(e),
      });
      switch ((e as Error & { response?: { status?: number } }).response?.status) {
        case 429:
          throw new Error(`[OSRMProvider] Too many requests on ${this.domain}`);
        default:
          throw e;
      }
    }
  }
}
