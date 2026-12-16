import {
  CarpoolAcquisitionStatusEnum,
  CarpoolAnomalyStatusEnum,
  CarpoolFraudStatusEnum,
  type Id,
  type Uuid,
} from "../common.ts";
import type { InsertableCarpool } from "./carpool.ts";

export interface SelectableCarpoolStatus {
  _id: Id;
  uuid: Uuid;
  created_at: Date;
  updated_at: Date;
  operator_id: Id;
  operator_journey_id: Uuid;
  operator_trip_id: Uuid;
  acquisition_status: CarpoolAcquisitionStatusEnum;
  fraud_status: CarpoolFraudStatusEnum;
  anomaly_status: CarpoolAnomalyStatusEnum;
}

export type SelectableCarpool = InsertableCarpool & SelectableCarpoolStatus;
