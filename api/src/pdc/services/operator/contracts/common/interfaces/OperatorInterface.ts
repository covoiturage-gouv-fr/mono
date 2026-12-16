import type { AddressInterface } from "../../../../../../shared/common/interfaces/AddressInterface.ts";
import type { BankInterface } from "../../../../../../shared/common/interfaces/BankInterface.ts";
import type { CompanyInterface } from "../../../../../../shared/common/interfaces/CompanyInterface.ts";
import type { ContactsInterface } from "../../../../../../shared/common/interfaces/ContactsInterface.ts";

export interface OperatorInterface {
  name: string;
  legal_name: string;
  siret: string;
  uuid: string;
  company?: CompanyInterface;
  address?: AddressInterface;
  bank?: BankInterface;
  contacts?: ContactsInterface;
  thumbnail?: string;
  cgu_accepted_at?: Date;
  cgu_accepted_by?: number;
}
