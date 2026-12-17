import type { CompanyInterface } from "../../../../../../shared/common/interfaces/CompanyInterface.ts";

export interface OperatorInterface {
  name: string;
  legal_name: string;
  siret: string;
  uuid: string;
  company?: CompanyInterface;
  cgu_accepted_at?: Date;
  cgu_accepted_by?: number;
}
