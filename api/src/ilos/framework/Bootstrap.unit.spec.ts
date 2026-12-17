import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  ConfigInterfaceResolver,
  kernel,
  type KernelInterface,
  type NewableType,
  serviceProvider,
} from "#/ilos/common/index.ts";
import { ServiceProvider } from "#/ilos/core/index.ts";
import { Bootstrap } from "./Bootstrap.ts";
import { Kernel } from "./Kernel.ts";

class TestBootstrap extends Bootstrap {
  build(): NewableType<KernelInterface> {
    return this.kernelWithServiceProviders();
  }
}

describe("Bootstrap", () => {
  it("extends the kernel with extra service providers and keeps its config", async () => {
    class DeclaredServiceProvider extends ServiceProvider {
      static readonly ilos = serviceProvider({});
    }
    class ExtraServiceProvider extends ServiceProvider {
      static readonly ilos = serviceProvider({});
    }
    class AppKernel extends Kernel {
      static override readonly ilos = kernel({ config: { hello: "world" }, children: [DeclaredServiceProvider] });
    }

    const CustomKernel = new TestBootstrap({
      kernel: () => AppKernel,
      serviceProviders: [ExtraServiceProvider],
    }).build();
    const k = new CustomKernel();
    await k.bootstrap();

    assert(k instanceof AppKernel);
    const container = k.getContainer();
    assert(container.get(DeclaredServiceProvider) instanceof DeclaredServiceProvider);
    assert(container.get(ExtraServiceProvider) instanceof ExtraServiceProvider);
    assert.deepStrictEqual(container.get(ConfigInterfaceResolver).get("hello"), "world");
  });
});
