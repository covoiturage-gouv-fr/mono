import sinon from "sinon";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { provider, serviceProvider as serviceProviderDecorator } from "#/ilos/common/meta.ts";
import { Extensions } from "#/ilos/core/index.ts";
import { ServiceProvider as AbstractServiceProvider } from "#/ilos/core/index.ts";
import { command } from "../command.ts";
import { runCommand } from "../commander.ts";
import { CommandExtension } from "./CommandExtension.ts";

function setup() {
  const fake = sinon.fake();
  class BasicCommand {
    static readonly ilos = command({
      signature: "hello <name>",
      description: "toto",
      options: [
        {
          signature: "-h, --hi",
          description: "Say hi",
        },
      ],
    });

    public async call(name: string, options?: unknown): Promise<string> {
      fake(name, options);
      return `Hello ${name}`;
    }
  }

  class ServiceProvider extends AbstractServiceProvider {
    static readonly ilos = serviceProviderDecorator({
      commands: [BasicCommand],
    });

    override extensions = [CommandExtension];
  }

  const serviceProvider = new ServiceProvider();

  return { serviceProvider, fake };
}

describe("CommandExtension", () => {
  it("should work", async () => {
    const { serviceProvider, fake } = setup();
    await serviceProvider.register();
    await serviceProvider.init();
    await runCommand(serviceProvider, ["", "", "hello", "john"]);
    assert.deepStrictEqual(fake.getCalls().pop()?.args, ["john", {}]);
  });
  it("injects command dependencies and registers every command", async () => {
    const fake = sinon.fake();
    class Greeter {
      static readonly ilos = provider();

      greet(name: string) {
        return `Hi ${name}`;
      }
    }
    class GreetCommand {
      static readonly ilos = command({ signature: "greet <name>" });
      static readonly inject = [Greeter] as const;

      private greeter: Greeter;
      constructor(greeter: Greeter) {
        this.greeter = greeter;
      }
      async call(name: string) {
        fake(this.greeter.greet(name));
      }
    }
    class NoopCommand {
      static readonly ilos = command({ signature: "noop" });

      async call() {
        fake("noop");
      }
    }
    class GreetServiceProvider extends AbstractServiceProvider {
      static readonly ilos = serviceProviderDecorator({
        providers: [Greeter],
        commands: [GreetCommand, NoopCommand],
      });

      override extensions = [Extensions.Providers, CommandExtension];
    }
    const sp = new GreetServiceProvider();
    await sp.register();
    await sp.init();
    await runCommand(sp, ["", "", "greet", "jane"]);
    await runCommand(sp, ["", "", "noop"]);
    assert.deepStrictEqual(fake.getCalls().map((c) => c.args[0]), ["Hi jane", "noop"]);
  });
});
