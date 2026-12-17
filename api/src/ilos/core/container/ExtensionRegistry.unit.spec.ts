import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  extension,
  type ExtensionInterface,
  type InitHookInterface,
  injectable,
  type NewableType,
  readExtensionConfig,
  type ServiceContainerInterface,
  serviceProvider,
} from "#/ilos/common/index.ts";
import { ServiceContainer } from "../foundation/ServiceContainer.ts";
import { ExtensionRegistry } from "./ExtensionRegistry.ts";

describe("ExtensionRegistry", () => {
  // deno-lint-ignore no-explicit-any -- configuration libre des extensions de test
  type Config = any;
  // deno-lint-ignore no-explicit-any -- données libres des extensions de test
  type Data = any;

  function setup() {
    class Registry {
      static readonly ilos = injectable();

      public db: Set<{ config: Config; data: Data }> = new Set();
    }

    function createExtensionRegistry(
      extensions: NewableType<ExtensionInterface>[],
      config: Config,
    ): [ExtensionRegistry, ServiceContainerInterface & InitHookInterface] {
      class CustomServiceContainer extends ServiceContainer {
        static readonly ilos = serviceProvider(config);
      }

      const sp = new CustomServiceContainer();
      const er = new ExtensionRegistry(sp);
      for (const ext of extensions) {
        er.register(ext);
      }
      return [er, sp];
    }

    function createExtension(config: Config): NewableType<ExtensionInterface> {
      class CustomExtension {
        static readonly ilos = extension(config);

        public data: Data;
        constructor(data: Data) {
          this.data = data;
        }
        init(serviceContainer: ServiceContainerInterface) {
          const registry = serviceContainer.get<Registry>("registry");
          registry.db.add({
            config: readExtensionConfig(this.constructor),
            data: this.data,
          });
        }
      }
      return CustomExtension;
    }
    return {
      createExtensionRegistry,
      createExtension,
      Registry,
    };
  }

  it("register extension", async () => {
    const { createExtension, createExtensionRegistry } = setup();
    const extension1 = createExtension({
      name: "hello",
    });

    const extension2 = createExtension({
      name: "world",
    });

    const [extensionRegistry] = createExtensionRegistry([
      extension1,
      extension2,
    ], {});
    const extensions = extensionRegistry.all();
    assert(Array.isArray(extensions));
    assert.deepStrictEqual(extensions.length, 2);
  });

  it("override extension", async () => {
    const { createExtension, createExtensionRegistry } = setup();
    const extension2 = createExtension({
      name: "world",
    });

    const extension2bis = createExtension({
      name: "world",
      autoload: true,
      override: true,
    });

    const [extensionRegistry] = createExtensionRegistry([
      extension2,
      extension2bis,
    ], {});
    const extensions = extensionRegistry.all();
    assert(Array.isArray(extensions));
    assert.deepStrictEqual(extensions.length, 1);
    assert.deepStrictEqual(extensions[0].autoload, true);
  });

  it("get appliable", async () => {
    const { createExtension, createExtensionRegistry } = setup();
    const extension1 = createExtension({
      name: "hello",
    });

    const extension2 = createExtension({
      name: "world",
    });

    const extension2bis = createExtension({
      name: "world",
      autoload: true,
      override: true,
    });

    const [extensionRegistry] = createExtensionRegistry([
      extension1,
      extension2,
      extension2bis,
    ], {
      hello: true,
    });

    const extensions = extensionRegistry.get();
    assert(Array.isArray(extensions));
    assert.deepStrictEqual(extensions.length, 2);

    const filtered = extensions.find((cfg) => cfg.name === "world");
    assert.deepStrictEqual(filtered?.autoload, true);
  });

  it("get ordered", async () => {
    const { createExtension, createExtensionRegistry } = setup();
    const extension1 = createExtension({
      name: "hello",
    });

    const extension2 = createExtension({
      name: "world",
    });

    const extension2bis = createExtension({
      name: "world",
      autoload: true,
      override: true,
      require: [extension1],
    });

    const [extensionRegistry] = createExtensionRegistry([
      extension2,
      extension1,
      extension2bis,
    ], {
      hello: true,
    });

    const extensions = extensionRegistry.get();
    assert(Array.isArray(extensions));
    assert.deepStrictEqual(extensions.length, 2);
    assert.deepStrictEqual(extensions[0].name, "hello");
    assert.deepStrictEqual(extensions[1].name, "world");
  });

  it("get complex ordered", async () => {
    const { createExtension, createExtensionRegistry } = setup();
    const ext6 = createExtension({
      name: "six",
      autoload: true,
    });
    const ext5 = createExtension({
      name: "five",
      autoload: true,
      require: [ext6],
    });
    const ext1 = createExtension({
      name: "one",
      autoload: true,
      require: [ext5, ext6],
    });
    const ext2 = createExtension({
      name: "two",
      autoload: true,
      require: [ext1],
    });
    const ext4 = createExtension({
      name: "four",
      autoload: true,
      require: [ext2],
    });
    const ext3 = createExtension({
      name: "three",
      autoload: true,
      require: [ext4],
    });

    const [extensionRegistry] = createExtensionRegistry([
      ext1,
      ext2,
      ext3,
      ext4,
      ext5,
      ext6,
    ], {
      hello: true,
    });

    const extensions = extensionRegistry.get();
    assert(Array.isArray(extensions));
    assert.deepStrictEqual(extensions.length, 6);
    assert.deepStrictEqual(
      extensions.map((e) => e.name) as string[],
      ["six", "five", "one", "two", "four", "three"],
    );
  });

  it("apply extension", async () => {
    const { Registry, createExtension, createExtensionRegistry } = setup();
    const extension1 = createExtension({
      name: "hello",
    });

    const extension2 = createExtension({
      name: "world",
    });

    const extension2bis = createExtension({
      name: "world",
      autoload: true,
      override: true,
      require: [extension1],
    });

    const [extensionRegistry, serviceProvider] = createExtensionRegistry([
      extension2,
      extension1,
      extension2bis,
    ], {
      hello: true,
    });

    extensionRegistry.apply();
    serviceProvider.bind(Registry, "registry");
    await serviceProvider.init();
    const registry = [...serviceProvider.get<{ db: Set<{ config: Config; data: Data }> }>("registry").db];
    assert(Array.isArray(registry));
    assert.deepStrictEqual(registry.length, 2);
    assert.deepStrictEqual(registry[0].config.name, "hello");
    assert.deepStrictEqual(registry[0].data, true);
    assert.deepStrictEqual(registry[1].config.name, "world");
    assert.deepStrictEqual(registry[1].data, undefined);
  });
});
