import {
  type CarpoolIncentive,
  type Distance,
  type Financial,
  type Id,
  type LicencePlate,
  type Name,
  OperatorClass,
  type Payment,
  type Phone,
  type Position,
  type Seat,
  type Uuid,
} from "../common.ts";

export interface InsertableCarpool {
  operator_id: Id;
  operator_journey_id: Uuid;
  operator_trip_id: Uuid;
  operator_class: OperatorClass;
  start_datetime: Date;
  start_position: Position;
  end_datetime: Date;
  end_position: Position;
  distance: Distance;
  licence_plate: LicencePlate | null;
  driver_identity_key: Uuid;
  driver_operator_user_id: Uuid;
  driver_phone: Phone | null;
  driver_phone_trunc: Phone | null;
  driver_travelpass_name: Name | null;
  driver_travelpass_user_id: Uuid | null;
  driver_revenue: Financial;
  passenger_identity_key: Uuid;
  passenger_operator_user_id: Uuid;
  passenger_phone: Phone | null;
  passenger_phone_trunc: Phone | null;
  passenger_travelpass_name: Name | null;
  passenger_travelpass_user_id: Uuid | null;
  passenger_over_18: boolean;
  passenger_seats: Seat;
  passenger_contribution: Financial;
  passenger_payments: Array<Payment> | null;
  incentives: Array<CarpoolIncentive>;
}

export interface UpdatableCarpool {
  operator_trip_id?: Uuid;
  operator_class?: OperatorClass;
  start_datetime?: Date;
  start_position?: Position;
  end_datetime?: Date;
  end_position?: Position;
  distance?: Distance;
  licence_plate?: LicencePlate;
  driver_identity_key?: Uuid;
  driver_operator_user_id?: Uuid;
  driver_phone?: Phone;
  driver_phone_trunc?: Phone;
  driver_travelpass_name?: Name;
  driver_travelpass_user_id?: Uuid;
  driver_revenue?: Financial;
  passenger_identity_key?: Uuid;
  passenger_operator_user_id?: Uuid;
  passenger_phone?: Phone;
  passenger_phone_trunc?: Phone;
  passenger_travelpass_name?: Name;
  passenger_travelpass_user_id?: Uuid;
  passenger_over_18?: boolean;
  passenger_seats?: Seat;
  passenger_contribution?: Financial;
  passenger_payments?: Array<Payment>;
  incentives?: Array<CarpoolIncentive>;
}

export interface WrittenCarpool {
  _id: Id;
  uuid: Uuid;
  created_at: Date;
  updated_at: Date;
  conflict: boolean;
}
