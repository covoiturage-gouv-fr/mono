export type Lat = number;
export type Lon = number;
export type Id = number;
export type Uuid = string;

export type Position = {
  lat: Lat;
  lon: Lon;
};

export type Distance = number;
export type LicencePlate = string;
export type Financial = number;
export type Seat = number;
export type Phone = string;
export type Name = string;
export type Siret = string;
export type GeoCode = string;
export type SerializableError = Error | string;

export const OperatorClass = {
  A: "A",
  B: "B",
  C: "C",
} as const;
export type OperatorClass = (typeof OperatorClass)[keyof typeof OperatorClass];

export type CarpoolIncentive = {
  index: number;
  siret: Siret;
  amount: Financial;
};

export const IncentiveCounterpartTarget = {
  Driver: "driver",
  Passenger: "passenger",
} as const;
export type IncentiveCounterpartTarget = (typeof IncentiveCounterpartTarget)[keyof typeof IncentiveCounterpartTarget];

export type CarpoolIncentiveCounterpart = {
  target: IncentiveCounterpartTarget;
  siret: Siret;
  amount: Financial;
};

export type Payment = {
  index: number;
  amount: Financial;
  siret: Siret;
  type: Name;
};

export type Payload = unknown;
export type ApiVersion = string;
export type CancelCode = string;
export type CancelMessage = string;

export const CarpoolStatusEnum = {
  AcquisitionError: "acquisition_error",
  ValidationError: "validation_error",
  NormalizationError: "normalization_error",
  TermsViolationError: "terms_violation_error",
  FraudError: "fraud_error",
  AnomalyError: "anomaly_error",
  Ok: "ok",
  Canceled: "canceled",
  Pending: "pending",
  Unknown: "unknown",
} as const;
export type CarpoolStatusEnum = (typeof CarpoolStatusEnum)[keyof typeof CarpoolStatusEnum];

export const CarpoolAcquisitionStatusEnum = {
  Received: "received",
  Updated: "updated",
  Processed: "processed",
  Failed: "failed",
  Canceled: "canceled",
  /** @deprecated */
  Expired: "expired",
  TermsViolationError: "terms_violation_error",
} as const;
export type CarpoolAcquisitionStatusEnum =
  (typeof CarpoolAcquisitionStatusEnum)[keyof typeof CarpoolAcquisitionStatusEnum];

export type TermsViolationErrorLabels = Array<string>;

export const MAX_TRIPS_PER_DAY = 4;

export type TermsViolationLabel =
  | "distance_too_short"
  | "too_many_trips_by_day"
  | "too_close_trips"
  | "expired";

export type TermsViolationErrorDetail =
  | { label: "too_many_trips_by_day"; metas: { driver: number; passenger: number; limit: number } }
  | { label: "distance_too_short" | "too_close_trips" | "expired" };

export type TermsViolationErrorDetails = Array<TermsViolationErrorDetail>;

export const CarpoolFraudStatusEnum = {
  Pending: "pending",
  Passed: "passed",
  Failed: "failed",
} as const;
export type CarpoolFraudStatusEnum = (typeof CarpoolFraudStatusEnum)[keyof typeof CarpoolFraudStatusEnum];

export const CarpoolAnomalyStatusEnum = {
  Pending: "pending",
  Passed: "passed",
  Failed: "failed",
} as const;
export type CarpoolAnomalyStatusEnum = (typeof CarpoolAnomalyStatusEnum)[keyof typeof CarpoolAnomalyStatusEnum];
