import { type ExtensionInterface, type NewableType, serviceProvider } from "../../../ilos/common/index.ts";
import { ServiceProvider as AbstractServiceProvider } from "../../../ilos/core/index.ts";
import { defaultMiddlewareBindings } from "../../providers/middleware/index.ts";
import { ValidatorExtension, ValidatorMiddleware } from "../../providers/validator/index.ts";
import { SaveAction } from "./actions/SaveAction.ts";
import { config } from "./config/index.ts";
import { binding as saveBinding } from "./contracts/save.schema.ts";
import { HonorRepositoryProvider } from "./providers/HonorRepositoryProvider.ts";

export class HonorServiceProvider extends AbstractServiceProvider {
  static readonly ilos = serviceProvider({
    config,
    providers: [HonorRepositoryProvider],
    validator: [saveBinding],
    middlewares: [...defaultMiddlewareBindings, [
      "validate",
      ValidatorMiddleware,
    ]],
    handlers: [SaveAction],
  });

  override readonly extensions: NewableType<ExtensionInterface>[] = [ValidatorExtension];
}
