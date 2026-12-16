import { assert, assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { ConfigInterfaceResolver, kernel, KernelInterface, NewableType, serviceProvider } from "@/ilos/common/index.ts";
import { ServiceProvider } from "@/ilos/core/index.ts";
import { Bootstrap } from "./Bootstrap.ts";
import { Kernel } from "./Kernel.ts";

class TestBootstrap extends Bootstrap {
  build(): NewableType<KernelInterface> {
    return this.kernelWithServiceProviders();
  }
}

describe("Bootstrap", () => {
  it("extends the kernel with extra service providers and keeps its config", async () => {
    @serviceProvider({})
    class DeclaredServiceProvider extends ServiceProvider {}
    @serviceProvider({})
    class ExtraServiceProvider extends ServiceProvider {}
    @kernel({ config: { hello: "world" }, children: [DeclaredServiceProvider] })
    class AppKernel extends Kernel {}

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
    assertEquals(container.get(ConfigInterfaceResolver).get("hello"), "world");
  });
});
