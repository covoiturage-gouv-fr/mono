import { taggedLogger } from "@/lib/logger/tagged.ts";
import type { MetadataAccessorInterface, SerializedAccessibleMetadataInterface } from "../../interfaces/index.ts";
import { UnknownMetaException } from "../exceptions/UnknownMetaException.ts";

const log = taggedLogger("[campaign]");

export class MetadataAccessor implements MetadataAccessorInterface {
  public readonly datetime: Date;
  public readonly data: Map<string, SerializedAccessibleMetadataInterface>;
  constructor(
    datetime: Date,
    data: Map<string, SerializedAccessibleMetadataInterface> = new Map(),
  ) {
    this.datetime = datetime;
    this.data = data;
  }

  static import(
    datetime: Date,
    data: Map<string, SerializedAccessibleMetadataInterface>,
  ): MetadataAccessor {
    return new MetadataAccessor(datetime, data);
  }

  export(): Array<SerializedAccessibleMetadataInterface> {
    return [...this.data.values()];
  }

  get(uuid: string): number {
    const meta = this.data.get(uuid);
    if (!meta || !("value" in meta)) {
      log.error("meta key not found", { uuid, keys: this.data.size });
      throw new UnknownMetaException(`${uuid} not found`);
    }
    return meta.value;
  }

  getRaw(uuid: string): SerializedAccessibleMetadataInterface {
    return this.data.get(uuid)!;
  }

  set(uuid: string, value: number): void {
    const data = this.getRaw(uuid);
    this.data.set(uuid, { ...data, value });
  }

  isEmpty(): boolean {
    return this.data.size === 0;
  }
}
