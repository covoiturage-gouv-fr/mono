import { type ExtensionInterface, type NewableType, serviceProvider } from "#/ilos/common/index.ts";
import { ServiceProvider as AbstractServiceProvider } from "#/ilos/core/index.ts";
import { CarpoolAcquisitionService } from "#/pdc/providers/carpool/index.ts";
import { CarpoolStatusService } from "#/pdc/providers/carpool/providers/CarpoolStatusService.ts";
import { GeoProvider } from "#/pdc/providers/geo/index.ts";
import { defaultMiddlewareBindings } from "#/pdc/providers/middleware/index.ts";
import { ValidatorExtension, ValidatorMiddleware } from "#/pdc/providers/validator/index.ts";
import { CancelJourneyAction } from "./actions/CancelJourneyAction.ts";
import { CreateJourneyAction } from "./actions/CreateJourneyAction.ts";
import { ListJourneyAction } from "./actions/ListJourneyAction.ts";
import { PatchJourneyAction } from "./actions/PatchJourneyAction.ts";
import { StatusJourneyAction } from "./actions/StatusJourneyAction.ts";
import { JourneyStatusCommand } from "./commands/JourneyStatusCommand.ts";
import { ProcessGeoCommand } from "./commands/ProcessGeoCommand.ts";
import { ShadowReplayCommand } from "./commands/ShadowReplayCommand.ts";
import { config } from "./config/index.ts";
import { VersionedValidatorMiddleware } from "./middlewares/VersionedValidatorMiddleware.ts";
import { binding as cancelBinding, bindingV3_5 as cancelBindingV3_5 } from "./contracts/cancel.schema.ts";
import { v3_5binding, v3binding } from "./contracts/create.schema.ts";
import { binding as listBinding, bindingV3_5 as listBindingV3_5 } from "./contracts/list.schema.ts";
import { binding as patchBinding, bindingV3_5 as patchBindingV3_5 } from "./contracts/patch.schema.ts";
import { binding as statusBinding, bindingV3_5 as statusBindingV3_5 } from "./contracts/status.schema.ts";

export class AcquisitionServiceProvider extends AbstractServiceProvider {
  static readonly ilos = serviceProvider({
    config,
    commands: [
      ProcessGeoCommand,
      JourneyStatusCommand,
      ShadowReplayCommand,
    ],
    providers: [
      GeoProvider,
      CarpoolAcquisitionService,
      CarpoolStatusService,
    ],
    validator: [
      v3binding,
      v3_5binding,
      listBinding,
      listBindingV3_5,
      cancelBinding,
      cancelBindingV3_5,
      statusBinding,
      statusBindingV3_5,
      patchBinding,
      patchBindingV3_5,
    ],
    middlewares: [...defaultMiddlewareBindings, [
      "validate",
      ValidatorMiddleware,
    ], [
      "validate.versioned",
      VersionedValidatorMiddleware,
    ]],
    handlers: [
      CancelJourneyAction,
      CreateJourneyAction,
      StatusJourneyAction,
      ListJourneyAction,
      PatchJourneyAction,
    ],
  });

  override readonly extensions: NewableType<ExtensionInterface>[] = [ValidatorExtension];
}
