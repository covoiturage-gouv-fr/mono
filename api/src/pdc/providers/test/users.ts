import type { PostgresConnection } from "#/ilos/connection-postgres/index.ts";
import sql, { fromObject, type RawValue } from "#/lib/pg/sql.ts";
import { PersonalDataProvider } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";

type TestUser = {
  email: string;
  firstname?: string | null;
  lastname?: string | null;
  role: string;
  // Autres colonnes de auth.users (login_siren, last_login_at, deletion_warned_at...)
  columns?: Record<string, RawValue>;
};

// Compte de test : auth.users + données personnelles (clés de l'environnement, version 1 sans clé).
export async function insertUser(
  connection: PostgresConnection,
  user: TestUser,
  personalData = new PersonalDataProvider(),
): Promise<number> {
  const { rows } = await connection.getClient().query<{ _id: number }>(
    sql`INSERT INTO auth.users (role) VALUES (${user.role}) RETURNING _id`,
  );
  const id = rows[0]._id;
  if (user.columns && Object.keys(user.columns).length) {
    await connection.getClient().query(sql`UPDATE auth.users SET ${fromObject(user.columns)} WHERE _id = ${id}`);
  }
  await personalData.save(connection.getClient(), id, {
    email: user.email,
    firstname: user.firstname ?? null,
    lastname: user.lastname ?? null,
  });
  return id;
}
