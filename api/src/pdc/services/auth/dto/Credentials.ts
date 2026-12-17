import {
  array,
  boolean,
  coerce,
  enums,
  type Infer,
  nullable,
  object,
  optional,
  pattern,
  size,
  string,
} from "#/lib/superstruct/index.ts";
import { Id } from "#/pdc/providers/superstruct/shared/index.ts";
/**
 * Definitions:
 *
 * -  `access_key`: The access key for the application.
 * -  `secret_key`: The secret key for the application.
 * -  `access_token`: The token returned after successful authentication with the access key and secret key.
 * -  `operator_id`: The ID of the operator associated with the access token.
 * -  `token_id`: The unique identifier for the access token used for retrieval.
 * -  `role`: The role associated with the access token, typically "application".
 * -  `label`, `created_at`, `last_used_at`, `created_by`: metadata kept in `auth.credentials`;
 *    null for keys created before the table or never used. `created_by.rpc_team` is true when a registry
 *    agent created the key: their name is then withheld.
 */

export const CredentialsPair = object({
  access_key: string(),
  secret_key: string(),
});
export type CredentialsPair = Infer<typeof CredentialsPair>;

export const CredentialsRole = enums(["application"]);
export type CredentialsRole = Infer<typeof CredentialsRole>;

export const Credentials = object({
  token_id: optional(string()),
  operator_id: Id,
  role: CredentialsRole,
});
export type Credentials = Infer<typeof Credentials>;

export const CredentialsWithMeta = object({
  ...Credentials.schema,
  label: nullable(string()),
  created_at: nullable(string()),
  last_used_at: nullable(string()),
  created_by: nullable(object({ firstname: nullable(string()), lastname: nullable(string()), rpc_team: boolean() })),
});
export type CredentialsWithMeta = Infer<typeof CredentialsWithMeta>;

// CRUD: DexClient
export type DexClientReadResult = Array<Credentials>;
export type DexClientCreateResult = CredentialsPair;
export type DexClientDeleteResult = void;

/**
 * CRUD: Credentials
 */

// Create
// Bidi overrides would let a label render misleadingly in the dashboard
// deno-lint-ignore no-control-regex
const PRINTABLE = /^[^\u0000-\u001F\u007F\u202A-\u202E\u2066-\u2069]*$/;
const Label = coerce(nullable(pattern(size(string(), 1, 100), PRINTABLE)), string(), (v) => v.trim() || null);

export const CreateCredentialsParams = object({
  operator_id: Id,
  label: optional(Label),
});
export type CreateCredentialsParams = Infer<typeof CreateCredentialsParams>;

export const CreateCredentialsResult = CredentialsPair;
export type CreateCredentialsResult = Infer<typeof CreateCredentialsResult>;

// Read
export const ReadCredentialsParams = object({
  operator_id: Id,
});
export type ReadCredentialsParams = Infer<typeof ReadCredentialsParams>;

export const ReadCredentialsResult = array(CredentialsWithMeta);
export type ReadCredentialsResult = Infer<typeof ReadCredentialsResult>;

//  Delete
export const DeleteCredentialsParams = object({
  operator_id: Id,
  token_id: string(),
});
export type DeleteCredentialsParams = Infer<typeof DeleteCredentialsParams>;
export type DeleteCredentialsResult = void;

// Create Access Token
export const CreateAccessTokenParams = CredentialsPair;
export type CreateAccessTokenParams = Infer<typeof CreateAccessTokenParams>;

export const CreateAccessTokenResult = object({
  access_token: string(),
});
export type CreateAccessTokenResult = Infer<typeof CreateAccessTokenResult>;
