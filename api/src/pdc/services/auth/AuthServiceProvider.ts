import { router, serviceProvider } from "../../../ilos/common/index.ts";
import { ServiceProvider as AbstractServiceProvider } from "../../../ilos/core/index.ts";
import { defaultMiddlewareBindings } from "../../providers/middleware/index.ts";
import { ValidatorMiddleware } from "../../providers/superstruct/ValidatorMiddleware.ts";
import { CreateAccessTokenAction } from "./actions/CreateAccessTokenAction.ts";
import { CreateCredentialsAction } from "./actions/CreateCredentialsAction.ts";
import { DeleteCredentialsAction } from "./actions/DeleteCredentialsAction.ts";
import { ReadCredentialsAction } from "./actions/ReadCredentialsAction.ts";
import { AuthRouter } from "./AuthRouter.ts";
import { ReencryptUsersCommand } from "./commands/ReencryptUsersCommand.ts";
import { UnlinkProConnectCommand } from "./commands/UnlinkProConnectCommand.ts";
import { config } from "./config/index.ts";
import { DexOIDCProvider } from "./providers/DexOIDCProvider.ts";
import { OperatorRepository } from "./providers/OperatorRepository.ts";
import { ProConnectOIDCProvider } from "./providers/ProConnectOIDCProvider.ts";
import { UserPersonalDataRepository } from "./providers/UserPersonalDataRepository.ts";
import { UserRepository } from "./providers/UserRepository.ts";
import { UserScopeRepository } from "./providers/UserScopeRepository.ts";

export class AuthServiceProvider extends AbstractServiceProvider {
  static readonly ilos = serviceProvider({
    config,
    providers: [
      UserScopeRepository,
      UserRepository,
      UserPersonalDataRepository,
      OperatorRepository,
      DexOIDCProvider,
      ProConnectOIDCProvider,
      [router, AuthRouter],
    ],
    middlewares: [
      ["validate", ValidatorMiddleware],
      ...defaultMiddlewareBindings,
    ],
    commands: [UnlinkProConnectCommand, ReencryptUsersCommand],
    handlers: [CreateAccessTokenAction, ReadCredentialsAction, CreateCredentialsAction, DeleteCredentialsAction],
  });
}
