import { type ExtensionInterface, type NewableType, serviceProvider } from "../../../ilos/common/index.ts";
import { ServiceProvider as AbstractServiceProvider } from "../../../ilos/core/index.ts";
import { defaultMiddlewareBindings } from "../../providers/middleware/index.ts";
import { ValidatorExtension, ValidatorMiddleware } from "../../providers/validator/index.ts";
import { FindByUuidOperatorAction } from "./actions/FindByUuidOperatorAction.ts";
import { FindOperatorAction } from "./actions/FindOperatorAction.ts";
import { config } from "./config/index.ts";
import { binding as findBinding } from "./contracts/find.schema.ts";
import { binding as findbyuuidBinding } from "./contracts/findbyuuid.schema.ts";
import { OperatorPgRepositoryProvider } from "./providers/OperatorPgRepositoryProvider.ts";

export class OperatorServiceProvider extends AbstractServiceProvider {
  static readonly ilos = serviceProvider({
    config,
    providers: [OperatorPgRepositoryProvider],
    validator: [
      findBinding,
      findbyuuidBinding,
    ],
    handlers: [
      FindByUuidOperatorAction,
      FindOperatorAction,
    ],
    middlewares: [...defaultMiddlewareBindings, [
      "validate",
      ValidatorMiddleware,
    ]],
    commands: [],
  });

  override readonly extensions: NewableType<ExtensionInterface>[] = [ValidatorExtension];
}
