import { ConfigInterfaceResolver, provider, type ProviderInterface } from "#/ilos/common/index.ts";
import { Sentry } from "./Sentry.ts";
import { sentryOptions } from "./options.ts";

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
      Sentry.init(sentryOptions({ dsn, environment, release }));
    }
  }

  getClient() {
    return Sentry;
  }
}
