import { provider } from "#/ilos/common/meta.ts";
import { remove } from "#/lib/file/index.ts";
import { BucketName, type S3ObjectList, S3StorageProvider } from "#/pdc/providers/storage/index.ts";

export abstract class StorageServiceInterfaceResolver {
  public async init(): Promise<void> {
    throw new Error("Not implemented");
  }
  public async list(): Promise<S3ObjectList> {
    throw new Error("Not implemented");
  }
  public async upload(_filepath: string): Promise<string> {
    throw new Error("Not implemented");
  }
  public async cleanup(_filepath: string): Promise<void> {
    throw new Error("Not implemented");
  }
}

export class StorageService {
  static readonly ilos = provider({
    identifier: StorageServiceInterfaceResolver,
  });
  static readonly inject = [S3StorageProvider] as const;

  protected s3StorageProvider: S3StorageProvider;
  private readonly bucket: BucketName = BucketName.Export;

  public constructor(
    s3StorageProvider: S3StorageProvider,
  ) {
    this.s3StorageProvider = s3StorageProvider;
  }

  public async init(): Promise<void> {
    await this.s3StorageProvider.init();
  }

  public async list(): Promise<S3ObjectList> {
    return await this.s3StorageProvider.list(this.bucket);
  }

  public async upload(filepath: string): Promise<string> {
    return await this.s3StorageProvider.upload(this.bucket, filepath);
  }

  public async getOneTimeSignedUrl(filename: string): Promise<string> {
    return await this.s3StorageProvider.getSignedUrl(this.bucket, filename, 60);
  }

  public async cleanup(filepath: string): Promise<void> {
    await remove(filepath);
  }
}
