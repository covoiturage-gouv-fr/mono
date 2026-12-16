import type { Payment } from "../interfaces/common.ts";

// JSON.stringify(null) would store the jsonb value 'null' instead of SQL NULL
export function serializePayments(payments: Array<Payment> | null | undefined): string | null {
  return payments ? JSON.stringify(payments) : null;
}
