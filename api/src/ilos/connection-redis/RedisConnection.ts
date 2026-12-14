import {
  ConnectionConfigurationType,
  ConnectionInterface,
  DestroyHookInterface,
  InitHookInterface,
} from "@/ilos/common/index.ts";
import { Redis, RedisOptions } from "dep:redis";

/**
 * This is a workaround to make `process` available to redisio library.
 * @fixme
 */
// type WindowProcess = Window & typeof globalThis & { process: NodeJS.Process };
// if (typeof globalThis !== "undefined") {
//   (window as WindowProcess).process = process;
// }

export class RedisConnection implements ConnectionInterface<Redis>, DestroyHookInterface, InitHookInterface {
  protected client: Redis | null = null;

  get connected(): boolean {
    // "wait" | "reconnecting" | "connecting" | "connect" | "ready" | "close" | "end";
    return this.getClient().status === "ready";
  }

  constructor(
    protected readonly config: ConnectionConfigurationType | string,
    protected readonly options: Partial<RedisOptions> = {},
  ) {}

  async init(): Promise<void> {
    await this.up();
  }

  async up() {
    if (!this.connected && this.getClient().status === "wait") {
      await this.getClient().connect();
    }
  }

  async destroy(): Promise<void> {
    await this.down();
  }

  async down(quitTimeoutMs = 2000) {
    if (!this.client || this.client.status === "end") return;

    if (this.client.status !== "ready") {
      // stops the reconnection loop that would keep the process alive
      const ended = new Promise((resolve) => this.client!.once("end", resolve));
      this.client.disconnect();
      await ended;
      return;
    }

    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        this.client.quit(),
        new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error("quit timeout")), quitTimeoutMs);
        }),
      ]);
    } catch (e) {
      if ((e as Error)?.message === "Connection is closed.") return;
      this.client.disconnect();
      if ((e as Error)?.message !== "quit timeout") throw e;
    } finally {
      clearTimeout(timer);
    }
  }

  getClient(): Redis {
    if (!this.client) {
      this.client = this.buildClient();
    }
    return this.client;
  }

  protected buildClient(): Redis {
    const defaultConfig = {
      maxRetriesPerRequest: null,
      enableReadyCheck: false,
      ...this.options,
    };

    if (typeof this.config === "string") {
      return new Redis(this.config, defaultConfig);
    }

    const conn = new Redis({
      ...defaultConfig,
      ...this.config,
    });

    return conn;
  }
}
