import {
  extension,
  MiddlewareInterface,
  NewableType,
  RegisterHookInterface,
  ServiceContainerInterface,
} from "@/ilos/common/index.ts";

export class Middlewares implements RegisterHookInterface {
  static readonly ilos = extension({
    name: "middlewares",
  });

  constructor(
    protected readonly middlewares: (NewableType<MiddlewareInterface> | [
      string,
      NewableType<MiddlewareInterface>,
    ])[],
  ) {
    //
  }

  public async register(
    serviceContainer: ServiceContainerInterface,
  ): Promise<void> {
    const container = serviceContainer.getContainer();
    const alias = this.middlewares;

    for (const def of alias) {
      if (Array.isArray(def)) {
        const [id, target] = def;
        container.bind(id).to(target);
      } else {
        container.bind(def).toSelf();
      }
    }
  }
}
