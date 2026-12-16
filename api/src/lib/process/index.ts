import { errorCode, taggedLogger } from "@/lib/logger/tagged.ts";
import process from "node:process";

const log = taggedLogger("[boot]", { maxLength: 512 });

const reason = (e: unknown): string => e instanceof Error ? e.message : String(e);

export const exit = (code: number | undefined) => {
  Deno.exit(code);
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
  return Deno.cwd();
}

export function registerOnSignal(
  signal: Deno.Signal,
  f: () => void | Promise<void>,
) {
  Deno.addSignalListener(signal, f);
  return () => Deno.removeSignalListener(signal, f);
}

export function registerGracefulShutdown(
  closeHandlers: Array<() => Promise<unknown>> = [],
  timeout = 30,
  exitFn: (code: number) => void = exit,
) {
  function gracefullShutDown(signal: Deno.Signal) {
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
  }: {
    exitOnUncaughtPromiseException?: boolean;
    timeout?: number;
  } = {},
) {
  async function uncaughtExceptionHandler(e: Event) {
    e.preventDefault();
    log.error("uncaught exception", { error: errorCode((e as ErrorEvent).error) });

    // shut down anyway after `timeout` seconds
    if (timeout) {
      setTimeout(() => {
        log.error("shutdown timeout");
        exit(1);
      }, timeout * 1000);
    }

    for (const handler of closeHandlers) {
      try {
        await Promise.resolve(handler());
      } catch (err) {
        log.error("close failed", { error: reason(err) });
      }
    }

    exit(1);
  }
  globalThis.addEventListener("error", uncaughtExceptionHandler);

  async function unhandledRejectionHandler(e: Event & { reason: unknown }) {
    log.error("unhandled rejection", { error: errorCode(e.reason) });
    e.preventDefault();

    // shut down anyway after `timeout` seconds
    if (timeout) {
      setTimeout(() => {
        log.error("shutdown timeout");
        exit(1);
      }, timeout * 1000);
    }

    for (const handler of closeHandlers) {
      try {
        await Promise.resolve(handler());
      } catch (err) {
        log.error("close failed", { error: reason(err) });
      }
    }

    if (exitOnUncaughtPromiseException) {
      exit(1);
    }
  }
  globalThis.addEventListener("unhandledrejection", unhandledRejectionHandler);

  return () => {
    globalThis.removeEventListener("error", uncaughtExceptionHandler);
    globalThis.removeEventListener(
      "unhandledrejection",
      unhandledRejectionHandler,
    );
  };
}
