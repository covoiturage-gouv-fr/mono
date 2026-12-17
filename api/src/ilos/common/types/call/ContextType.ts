export type ContextType = {
  channel: {
    service: string;
    transport?: string;
    metadata?: unknown;
  };
  call?: {
    // deno-lint-ignore no-explicit-any -- utilisateur typé par les consommateurs (property access)
    user: any;
    metadata?: unknown;
    api_version_range?: string;
  };
};
