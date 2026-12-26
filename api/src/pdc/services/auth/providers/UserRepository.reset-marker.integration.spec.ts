import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql from "#/lib/pg/sql.ts";
import { PersonalDataProvider } from "#/pdc/providers/personal-data/PersonalDataProvider.ts";
import { type DbContext, insertUser, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { UserRepository } from "./UserRepository.ts";
import { UserScopeRepository } from "./UserScopeRepository.ts";

describe("UserRepository reset deletion marker on login", () => {
  let db: DbContext;
  let repository: UserRepository;
  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new UserRepository(db.connection, new UserScopeRepository(db.connection), new PersonalDataProvider());
    await insertUser(db.connection, {
      email: "login@reset.test",
      firstname: "L",
      lastname: "L",
      role: "operator.user",
      columns: {
        last_login_at: sql`now() - '13 months'::interval`,
        deletion_warned_at: sql`now() - '2 days'::interval`,
      },
    });
  });
  afterAll(async () => {
    await after(db);
  });

  it("clears deletion_warned_at and refreshes last_login_at", async () => {
    await repository.authenticateByEmail("login@reset.test");
    const { rows } = await db.connection.getClient().query<{ deletion_warned_at: string | null; recent: boolean }>(sql`
      SELECT deletion_warned_at, last_login_at > now() - '1 minute'::interval AS recent
      FROM auth.users u JOIN auth.user_personal_data pd ON pd.user_id = u._id
      WHERE pd.email_index = 'login@reset.test'`);
    assert.deepStrictEqual(rows[0].deletion_warned_at, null);
    assert.deepStrictEqual(rows[0].recent, true);
  });
});
