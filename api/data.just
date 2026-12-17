# Migrate the schemas and seed test data
[group('database')]
seed:
  deno run {{ deno_flags }} src/db/cmd-seed.ts

# Generate a synthetic dataset from a profile (src/db/synthetic/README.md), on a migrated base with geo.perimeters loaded
# ex: just seed-synthetic pentest [YYYY-MM-DD]
[group('database')]
seed-synthetic profile date="":
  deno run {{ deno_flags }} src/db/cmd-seed-synthetic.ts {{ quote(profile) }} {{ if date != "" { quote(date) } else { "" } }}

# Generate a fake dataset (src/db/fake): APP_ENV local/test/dev/pentest/recette only, never NODE_ENV=production,
# and on a non-local database only with --allow-host
# ex: just fake-generate --seed 42 --scale small [--date YYYY-MM-DD] [--reset] [--dex]
[group('database')]
fake-generate *args:
  node {{ node_flags }} src/db/fake/main.ts {{ args }}
