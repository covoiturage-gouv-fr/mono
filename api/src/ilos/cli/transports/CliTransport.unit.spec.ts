import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  command as commandDecorator,
  type ExtensionInterface,
  kernel as kernelDecorator,
  type NewableType,
} from "#/ilos/common/index.ts";
import { Kernel } from "#/ilos/core/index.ts";
import sinon from "sinon";
import { CommandExtension } from "../extensions/CommandExtension.ts";
import { CliTransport } from "./CliTransport.ts";

describe("Cli transport", () => {
  const fake = sinon.fake();
  class BasicCommand {
    static readonly ilos = commandDecorator({
      signature: "hello <name>",
      description: "The hello world command",
      options: [
        {
          signature: "-h, --hi",
          description: "Say hi",
        },
      ],
    });

    public async call(name: string, options?: unknown): Promise<void> {
      fake(name, options);
    }
  }

  class BasicKernel extends Kernel {
    static readonly ilos = kernelDecorator({
      commands: [BasicCommand],
    });

    override readonly extensions: NewableType<ExtensionInterface>[] = [CommandExtension];
  }

  const kernel = new BasicKernel();
  it("should work", async () => {
    await kernel.bootstrap();
    const cliTransport = new CliTransport(kernel);
    await cliTransport.up(["", "", "hello", "john"]);
    assert.deepStrictEqual(fake.getCalls().pop()?.args, ["john", {}]);
  });
});
