import assert from "node:assert/strict";
import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import sql from "#/lib/pg/sql.ts";
import { type DbContext, makeDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { UserRepository } from "./UserRepository.ts";
import { UserScopeRepository } from "./UserScopeRepository.ts";

describe("UserRepository reset deletion marker on login", () => {
  let db: DbContext;
  let repository: UserRepository;
  const { before, after } = makeDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new UserRepository(db.connection, new UserScopeRepository(db.connection));
    await db.connection.getClient().query(
      sql`INSERT INTO auth.users (email, firstname, lastname, role, last_login_at, deletion_warned_at)
      VALUES ('login@reset.test', 'L', 'L', 'operator.user', now() - '13 months'::interval, now() - '2 days'::interval)`,
    );
  });
  afterAll(async () => {
    await after(db);
  });

  it("clears deletion_warned_at and refreshes last_login_at", async () => {
    await repository.authenticateByEmail("login@reset.test");
    const { rows } = await db.connection.getClient().query<{ deletion_warned_at: string | null; recent: boolean }>(sql`
      SELECT deletion_warned_at, last_login_at > now() - '1 minute'::interval AS recent
      FROM auth.users WHERE email = 'login@reset.test'`);
    assert.deepStrictEqual(rows[0].deletion_warned_at, null);
    assert.deepStrictEqual(rows[0].recent, true);
  });
});
