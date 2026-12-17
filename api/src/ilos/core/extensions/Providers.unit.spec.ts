import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { type InitHookInterface, provider, serviceProvider } from "@/ilos/common/index.ts";
import { ServiceContainer } from "../foundation/ServiceContainer.ts";
import { Providers } from "./Providers.ts";

describe("Providers extension", () => {
  it("works with single binding", async () => {
    abstract class ProviderResolver {
      scream(): string {
        throw new Error();
      }
    }

    class Provider {
      static readonly ilos = provider({
        identifier: ProviderResolver,
      });

      scream(): string {
        return "AAA";
      }
    }

    class ServiceProvider extends ServiceContainer {
      static readonly ilos = serviceProvider({
        providers: [Provider],
      });

      extensions = [Providers];
    }
    const test = new ServiceProvider();

    await test.register();

    const screamer = test.getContainer().get(ProviderResolver);
    assert.deepStrictEqual(screamer.scream(), "AAA");
  });

  it("works with multiple bindings", async () => {
    abstract class ProviderResolver {
      screamed = 0;
      scream(): string {
        throw new Error("Not implemented");
      }
    }

    class Provider {
      static readonly ilos = provider({
        identifier: [ProviderResolver, "aaa"],
      });

      screamed = 0;
      scream(): string {
        this.screamed = 1;
        return "AAA";
      }
    }

    class ServiceProvider extends ServiceContainer {
      static readonly ilos = serviceProvider({
        providers: [Provider],
      });

      extensions = [Providers];
    }

    const test = new ServiceProvider();

    await test.register();
    const container = test.getContainer();
    const screamer = container.get(ProviderResolver);
    assert.deepStrictEqual(screamer.scream(), "AAA");
    const screamer1 = container.get<ProviderResolver>("aaa");
    assert.deepStrictEqual(screamer1.screamed, 1);
  });

  it("works with init hook", async () => {
    abstract class ProviderResolver {
      scream(): string {
        throw new Error("Not implemented");
      }
    }

    class Provider implements InitHookInterface {
      static readonly ilos = provider({
        identifier: ProviderResolver,
      });

      screamType = "AAA";
      init() {
        this.screamType = "BBB";
      }
      scream(): string {
        return this.screamType;
      }
    }

    class ServiceProvider extends ServiceContainer {
      static readonly ilos = serviceProvider({
        providers: [Provider],
      });

      extensions = [Providers];
    }
    const test = new ServiceProvider();

    await test.register();
    await test.init();

    const screamer = test.getContainer().get(ProviderResolver);
    assert.deepStrictEqual(screamer.scream(), "BBB");
  });
});
