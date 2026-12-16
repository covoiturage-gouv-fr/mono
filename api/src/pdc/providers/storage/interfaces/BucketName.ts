export const BucketName = {
  Export: "export",
  APDF: "appels-de-fonds",
} as const;
export type BucketName = (typeof BucketName)[keyof typeof BucketName];
