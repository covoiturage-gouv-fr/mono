/**
 * Peut être un code siren d'une EPCI ou d'une AOM
 */
export interface ParamsInterface {
  siren: string;
}

export interface SingleResultInterface {
  reg_name: string | null;
  reg_siren: string | null;

  aom_name: string | null;
  aom_siren: string | null;

  epci_name: string | null;
  epci_siren: string | null;

  dep_name: string | null;
  dep_siren: string | null;

  coms: Array<{ insee: string; name: string }>;
}

export type ResultInterface = SingleResultInterface;

export const handlerConfig = {
  service: 'territory',
  method: 'findGeoBySiren',
} as const;
export const signature = `${handlerConfig.service}:${handlerConfig.method}` as const;
