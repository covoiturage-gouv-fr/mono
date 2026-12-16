import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import process from "node:process";

const log = taggedLogger("[boot]", { maxLength: 512 });

const reason = (e: unknown): string => e instanceof Error ? e.message : String(e);

export const exit = (code: number | undefined) => {
  process.exit(code);
};

export const MAX_SHUTDOWN_MS = 10_000;

export async function runAndExit(
  run: () => Promise<unknown>,
  shutdown: () => Promise<unknown>,
  { exit: exitFn = exit, maxShutdownMs = MAX_SHUTDOWN_MS }: {
    exit?: (code: number) => void;
    maxShutdownMs?: number;
  } = {},
) {
  let code = 0;
  try {
    await run();
  } catch (err) {
    log.error("command failed", { error: reason(err) });
    code = 1;
  }

  let timer: ReturnType<typeof setTimeout> | undefined;
  const timedOut = new Promise<void>((resolve) => {
    timer = setTimeout(() => {
      log.error("shutdown timeout", {
        activeResources: (process as unknown as { getActiveResourcesInfo(): string[] }).getActiveResourcesInfo().join(
          ",",
        ),
      });
      resolve();
    }, maxShutdownMs);
  });
  try {
    await Promise.race([shutdown(), timedOut]);
  } catch (err) {
    log.error("shutdown failed", { error: reason(err) });
    code = 1;
  }
  clearTimeout(timer);
  exitFn(code);
}

export function cwd(): string {
  return process.cwd();
}

export function registerOnSignal(
  signal: NodeJS.Signals,
  f: () => void | Promise<void>,
) {
  process.on(signal, f);
  return () => void process.off(signal, f);
}

export function registerGracefulShutdown(
  closeHandlers: Array<() => Promise<unknown>> = [],
  timeout = 30,
  exitFn: (code: number) => void = exit,
) {
  function gracefullShutDown(signal: NodeJS.Signals) {
    return async () => {
      log.info("shutdown start", { signal });
      // shut down anyway after `timeout` seconds
      if (timeout) {
        setTimeout(() => {
          log.error("shutdown timeout");
          exitFn(1);
        }, timeout * 1000);
      }

      let isError = false;
      for (const handler of closeHandlers) {
        try {
          await Promise.resolve(handler());
        } catch (err) {
          log.error("shutdown handler failed", { error: reason(err) });
          isError = true;
        }
      }
      if (isError) {
        exitFn(1);
      }

      log.info("shutdown done");
      exitFn(0);
    };
  }
  const disposers = [
    registerOnSignal("SIGINT", gracefullShutDown("SIGINT")),
    registerOnSignal("SIGTERM", gracefullShutDown("SIGTERM")),
  ];
  return () => disposers.forEach((d) => d());
}

export function catchErrors(
  closeHandlers: Array<() => Promise<unknown>> = [],
  {
    exitOnUncaughtPromiseException = true,
    timeout = 30,
    exitFn = exit,
  }: {
    exitOnUncaughtPromiseException?: boolean;
    timeout?: number;
    exitFn?: (code: number) => void;
  } = {},
) {
  async function shutdown(): Promise<void> {
    // shut down anyway after `timeout` seconds
    if (timeout) {
      setTimeout(() => {
        log.error("shutdown timeout");
        exitFn(1);
      }, timeout * 1000);
    }

    for (const handler of closeHandlers) {
      try {
        await Promise.resolve(handler());
      } catch (err) {
        log.error("close failed", { error: reason(err) });
      }
    }
  }

  async function uncaughtExceptionHandler(error: unknown) {
    log.error("uncaught exception", { error: errorCode(error) });
    await shutdown();
    exitFn(1);
  }
  process.on("uncaughtException", uncaughtExceptionHandler);

  async function unhandledRejectionHandler(error: unknown) {
    log.error("unhandled rejection", { error: errorCode(error) });
    await shutdown();
    if (exitOnUncaughtPromiseException) {
      exitFn(1);
    }
  }
  process.on("unhandledRejection", unhandledRejectionHandler);

  return () => {
    process.off("uncaughtException", uncaughtExceptionHandler);
    process.off("unhandledRejection", unhandledRejectionHandler);
  };
}
