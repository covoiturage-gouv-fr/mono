import type { KernelInterface, ServiceContainerInterface } from "../core/index.ts";
import type { TransportInterface } from "../transport/index.ts";
import type { NewableType } from "../shared/index.ts";

export type BootstrapType = {
  serviceProviders?: NewableType<ServiceContainerInterface>[];
  transport?: {
    [key: string]: (kernel: KernelInterface) => TransportInterface;
  };
  kernel?(): NewableType<KernelInterface>;
};
