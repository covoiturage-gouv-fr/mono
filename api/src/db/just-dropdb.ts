import process from "node:process";
import pg from "dep:pg";

// Get connection string from environment variable
const connectionString = process.argv[2] || process.env.APP_POSTGRES_URL;
if (!connectionString) {
  console.error("APP_POSTGRES_URL environment variable or 1st CLI argument is not set.");
  process.exit(1);
}

// absent de @types/pg
const { escapeIdentifier } = pg as unknown as { escapeIdentifier(s: string): string };

const client = new pg.Client({ connectionString });

try {
  await client.connect();

  // List all databases starting with 'test_'
  const res = await client.query<{ datname: string }>(
    `SELECT datname FROM pg_database WHERE datname LIKE 'test\\_%' ESCAPE '\\';`,
  );

  for (const db of res.rows.map((row) => row.datname)) {
    await client.query("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1", [db]);
    await client.query(`DROP DATABASE IF EXISTS ${escapeIdentifier(db)}`);
    console.log(`  - Dropped database: ${db}`);
  }
} catch (err) {
  console.error("Error:", Error.isError(err) ? err.message : err);
} finally {
  await client.end();
}
