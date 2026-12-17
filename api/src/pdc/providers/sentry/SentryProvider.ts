import { ConfigInterfaceResolver, provider, type ProviderInterface } from "#/ilos/common/index.ts";
import { errorCode, taggedLogger } from "#/lib/logger/tagged.ts";
import { Sentry } from "./Sentry.ts";
import { scrubRequest } from "./scrub.ts";

const log = taggedLogger("[sentry]");

export class SentryProvider implements ProviderInterface {
  static readonly ilos = provider();
  static readonly inject = [ConfigInterfaceResolver] as const;

  protected config: ConfigInterfaceResolver;
  constructor(config: ConfigInterfaceResolver) {
    this.config = config;
  }

  boot(): void {
    const dsn = this.config.get("sentry.dsn", "");
    const environment = this.config.get("sentry.environment", "");
    const release = this.config.get("sentry.version", "");

    if (dsn !== "" && environment !== "" && release !== "") {
      Sentry.init({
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
      });
    }
  }

  getClient() {
    return Sentry;
  }
}
