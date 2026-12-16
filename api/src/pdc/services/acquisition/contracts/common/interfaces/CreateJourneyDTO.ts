import { OperatorClass } from "#/pdc/providers/carpool/interfaces/common.ts";

export interface Incentive {
  index: number;
  amount: number;
  siret: string;
}

export interface TimeGeoPoint {
  lat: number;
  lon: number;
  datetime: Date;
}

interface Identity {
  operator_user_id: string;
  identity_key: string;
  travel_pass?: {
    name: string;
    user_id: string;
  };
  phone?: string;
  phone_trunc?: string;
  driving_license?: string;
  over_18?: boolean;
}

interface Payment {
  index: number;
  amount: number;
  type: string;
  siret: string;
}

interface Driver {
  identity: Identity;
  revenue: number;
}

interface Passenger {
  identity: Identity;
  contribution: number;
  payments?: Array<Payment>;
  seats?: number;
}

export interface CreateJourneyDTO {
  operator_journey_id: string;
  operator_class: OperatorClass;
  incentives: Array<Incentive>;
  start: TimeGeoPoint;
  end: TimeGeoPoint;
  distance: number;
  driver: Driver;
  passenger: Passenger;
  licence_plate?: string;
  operator_trip_id: string;
}
