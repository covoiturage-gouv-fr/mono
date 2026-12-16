import { CommandExtension } from "#/ilos/cli/index.ts";
import { kernel } from "#/ilos/common/index.ts";
import { Extensions, Kernel as BaseKernel } from "#/ilos/core/index.ts";
import { cwd } from "#/lib/process/index.ts";

export class Kernel extends BaseKernel {
  static readonly ilos = kernel({
    config: cwd(),
  });

  readonly extensions = [
    Extensions.Config,
    CommandExtension,
    Extensions.Middlewares,
    Extensions.Providers,
    Extensions.Handlers,
  ];
}
