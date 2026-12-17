import {
  type CommandInterface,
  extension,
  type NewableType,
  type RegisterHookInterface,
  type ServiceContainerInterface,
} from "#/ilos/common/index.ts";
import { identifierList } from "../constants.ts";

export class CommandExtension implements RegisterHookInterface {
  static readonly ilos = extension({
    name: "commands",
    autoload: true,
  });

  readonly commands: NewableType<NewableType<CommandInterface>>[];
  constructor(commands: NewableType<NewableType<CommandInterface>>[] = []) {
    this.commands = commands;
  }

  register(serviceContainer: ServiceContainerInterface) {
    for (const command of this.commands) {
      serviceContainer.getContainer().bind(command).toSelf();
      serviceContainer.getContainer().root.bind(identifierList).toConstantValue(() =>
        serviceContainer.getContainer().get(command)
      );
    }
  }
}
