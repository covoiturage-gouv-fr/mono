import type { NodeOptions } from "@sentry/node-core/light";
import { Sentry } from "./Sentry.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { scrubRequest } from "./scrub.ts";

const log = taggedLogger("[sentry]");

type SentryConfig = { dsn: string; environment: string; release: string };

export function sentryOptions({ dsn, environment, release }: SentryConfig): NodeOptions {
  return {
    dsn,
    release: `pdc-api@${release}`,
    environment,
    integrations: [
      Sentry.requestDataIntegration({ include: { cookies: false, headers: false, data: false } }),
    ],
    beforeSend(event, hint) {
      scrubRequest(event);
      if (!("transaction" in event)) return event;

      // filter out 401 errors on RPC route only, keep on REST routes
      if (
        "originalException" in hint &&
        (event.transaction as string).indexOf("/rpc") > -1 &&
        (hint.originalException as object).toString().indexOf("Unauthorized") > -1
      ) {
        return null;
      }

      log.info("event", {
        event_id: event.event_id,
        transaction: event.transaction,
        error: errorCode(hint.originalException),
      });

      return event;
    },
  };
}
