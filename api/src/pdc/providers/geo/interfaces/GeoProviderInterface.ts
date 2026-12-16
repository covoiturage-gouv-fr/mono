import type { GeoInterface, PartialGeoInterface } from "./GeoInterface.ts";
import type { GeoCoderInterface } from "./GeoCoderInterface.ts";
import type { InseeCoderInterface } from "./InseeCoderInterface.ts";
import type { RouteMeta, RouteMetaProviderInterface } from "./RouteMetaProviderInterface.ts";
import type { PointInterface } from "./PointInterface.ts";
import type { InseeReverseCoderInterface } from "./InseeReverseCoderInterface.ts";

export interface GeoProviderInterface
  extends GeoCoderInterface, InseeCoderInterface, RouteMetaProviderInterface, InseeReverseCoderInterface {
  checkAndComplete(data: PartialGeoInterface): Promise<GeoInterface>;
}

export abstract class GeoProviderInterfaceResolver implements GeoProviderInterface {
  async inseeToPosition(insee: string): Promise<PointInterface> {
    throw new Error();
  }

  async literalToPosition(literal: string): Promise<PointInterface> {
    throw new Error();
  }

  async positionToInsee(geo: PointInterface): Promise<string> {
    throw new Error();
  }

  async getRouteMeta(
    start: PointInterface,
    end: PointInterface,
  ): Promise<RouteMeta> {
    throw new Error();
  }

  async checkAndComplete(data: PartialGeoInterface): Promise<GeoInterface> {
    throw new Error();
  }
}
