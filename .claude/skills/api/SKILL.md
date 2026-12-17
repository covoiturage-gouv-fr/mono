---
name: api
description: Use when working on the Node/TypeScript backend API — creating actions, repositories, service providers, or modifying routing. Covers ILOS framework patterns (static fields, no decorators), SQL queries, tests, and Docker stack.
---

# API Developer Skill

> **Read `api/README.md` first** for setup, commands, and configuration.

## ILOS Framework (IoC)

The API uses a custom IoC framework (ILOS). The container is in-house (`api/src/ilos/core/container/Container.ts`, singleton-only); Inversify and `reflect-metadata` are gone.

Code runs on Node native TypeScript (type stripping): no decorators, no enums, no parameter properties. ILOS metadata lives in static fields.

### Static fields (replace decorators)

| Field | Purpose |
|-------|---------|
| `static readonly ilos = handler({...})` | Action handler: service, method, middlewares, API routes |
| `static readonly ilos = serviceProvider({...})` | Service provider: handlers, commands, validators, providers, middlewares |
| `static readonly ilos = provider()` | Injectable service class (runs `init` hook) |
| `static readonly ilos = middleware()` | Middleware class |
| `static readonly ilos = command({...})` | CLI command: signature, description, options |
| `static readonly inject = [Dep1, Dep2] as const` | Constructor dependency tokens, same order as the constructor parameters (omit when none) |

Builders come from `#/ilos/common/index.ts` (`api/src/ilos/common/meta.ts`).

### Key Components

- **Kernel** (`api/src/pdc/proxy/Kernel.ts`): Registers all service providers, connections, and commands
- **Service Providers**: Each domain module is a service provider that registers actions and repositories
- **Actions**: Extend `Action` class, implement `handle(params, context)` method
- **Repositories**: Database access layer using PostgreSQL

## Service Provider Structure

Each service follows this pattern:

```
services/<name>/
├── <Name>ServiceProvider.ts   # Registers all components
├── actions/                   # Action handlers
├── repositories/              # Database access
├── contracts/                 # TypeScript interfaces
├── commands/                  # CLI commands (optional)
└── config/                    # Service configuration
```

## Action Pattern

Real example: `api/src/pdc/services/acquisition/actions/CreateJourneyAction.ts`.

```typescript
import { type ContextType, handler, ValidatorInterfaceResolver } from "#/ilos/common/index.ts";
import { Action as AbstractAction } from "#/ilos/core/index.ts";

export class CreateJourneyAction extends AbstractAction {
  static readonly ilos = handler({
    ...handlerConfig, // service, method, version
    middlewares: [...copyGroupIdAndApplyGroupPermissionMiddlewares({ operator: "operator.acquisition.create" })],
    apiRoute: { path: "/journeys", method: "POST", successHttpCode: 201 },
  });
  static readonly inject = [ValidatorInterfaceResolver, CarpoolAcquisitionService] as const;

  private validator: ValidatorInterfaceResolver;
  private acquisitionService: CarpoolAcquisitionService;
  constructor(validator: ValidatorInterfaceResolver, acquisitionService: CarpoolAcquisitionService) {
    super();
    this.validator = validator;
    this.acquisitionService = acquisitionService;
  }

  protected override async handle(params: ParamsInterface, context: ContextType): Promise<ResultInterface> {
    // Implementation
  }
}
```

Syntax rules (checked by `just check-erasable`): explicit field declarations and constructor assignments (no `constructor(private x: X)`), `import type` / `type` modifier for type-only imports, `as const` objects instead of `enum`, no namespaces with values, `override` keyword on overridden members.

## Repository Pattern

Always use the `sql` template literal for parameterized queries:

```typescript
import sql from "#/lib/pg/sql.ts";

const result = await this.connection.getClient().query(sql`
  SELECT * FROM carpools WHERE id = ${id}
`);
```

No ORM is used. The driver is node-postgres (`pg`) and `PostgresConnection` (`#/ilos/connection-postgres/index.ts`) is the single provider: inject it, then use the native API (`getClient()` returns the `pg.Pool`; `await pool.connect()` gives a `PoolClient` for transactions: BEGIN/COMMIT, on failure `rollback(client)` then `client.release(failure)`). Rows are in `result.rows`. int8 and numeric are decoded as numbers, `date` as UTC midnight (see `pgTypes.ts`). `pool.query()` keeps the pooled connection after an ordinary SQL error (replaced on 25006, 08xxx, 57Pxx or a non-SQL error). `APP_POSTGRES_TIMEOUT` (ms, default 60000, 0 = none) sets statement/query/idle-in-transaction timeouts. Pool: `APP_POSTGRES_POOL_SIZE` (default 13). A bigint sent to the API as a string (e.g. `legacy_id`) must be cast `::text` in SQL.

Large result sets: `cursor<T>(connection.getClient(), query)` (from `#/ilos/connection-postgres/index.ts`) wraps `DECLARE ... CURSOR` / `FETCH FORWARD` on a dedicated client. Always dispose it (`await using cursor = ...`), then iterate `cursor.read(rowCount)` (async generator of row batches). Example: `api/src/pdc/services/policy/providers/TripRepositoryProvider.ts`.

## API Routing

- **External REST**: `GET/POST/PUT/DELETE /v3/{service}/{action}`
- **Internal RPC**: `POST /rpc` with `{ "method": "service:action", "params": {...} }`

Routes defined in `api/src/pdc/proxy/HttpTransport.ts`.
External routes should be defined in the `apiRoute` of the action `handler({...})`.
Internal RPC calls are being migrated to shared providers in `api/src/pdc/providers`.

## Service Modules

Located in `api/src/pdc/services/`:

| Service | Purpose |
|---------|---------|
| `acquisition` | Trip data capture from operators |
| `auth` | Authentication (JWT, ProConnect, Dex) |
| `dashboard` | CRUD for users, operators, territories for `app-partners` |
| `export` | Data export functionality |
| `policy` | Carpooling campaigns |
| `operator` | Operator management |
| `territory` | Territory/jurisdiction management |
| `apdf` | APDF reporting |
| `cee` | Mobility tax incentive (CEE) |
| `honor` | PDF certificate generation |
| `geo` | Geolocation services |
| `company` | Company lookup (INSEE API) |

## Shared Types

Common interfaces and schemas live in `api/src/shared/` — import with `#/shared/...`. Service-specific types go in the service `contracts/`.

## Docker Compose Overlays

- `docker-compose.base.yml` - Service definitions (no exposed ports)
- `docker-compose.dev.yml` - Exposes ports for localhost development (default `just dc`)
- `docker-compose.proxy.yml` - Adds Traefik for *.covoiturage.test domains
- `docker-compose.e2e.yml` - E2E test configuration (`just dc_e2e`)

Run `just add-hosts` to add domain aliases to /etc/hosts.

## Imports and dependencies

- Internal imports: `import { x } from "#/lib/..."` (`#/*` -> `./src/*`, `imports` in `api/package.json`). No `@/` alias, no `dep:` alias, no deep relative paths. Keep the `.ts` extension.
- Third-party imports use the real package name (`import pg from "pg"`, `"date-fns/locale"`) and `node:` for built-ins. No `jsr:`.
- Dependencies come from npm with exact pins in `api/package.json` + `package-lock.json`. `.npmrc` is hardened (`ignore-scripts`, `save-exact`, `engine-strict`, `allow-git=none`, `min-release-age=7`, `audit-level=high`). Prefer in-house code or a Node built-in to a new dependency.
- Until the runtime switch, Deno still runs the code and reads `package.json`: mirror the pin in `api/deno.jsonc` (`"pg": "npm:pg@8.23.1"`, checked by `just check-pins`) and regenerate `deno.lock` (`just lock`).
- After a rebase, re-run the codemod: `deno run -A api/scripts/codemods/portable-imports.ts` (`--check` to verify).
- Line width: 120 (`deno fmt`).

## Tests

- `node:test` (`describe`, `it`) + `node:assert/strict`. Helpers in `api/src/lib/test/`: `assert.ts` (`assertRejects`, ... same overloads as `@std/assert`) and `mock.ts` (`stub`, with `using` support).
- Suffixes: `*.unit.spec.ts` (no stack), `*.integration.spec.ts` (compose stack, see `tests-e2e` skill).
- TDD: write the failing spec first. For a class with `inject`, build it by hand in the spec (`new MyAction(stubA, stubB)`).

## Commands (from `api/`, see `api/justfile`)

| Recipe | Purpose |
|--------|---------|
| `just node-install` | `npm ci --ignore-scripts` |
| `just node-typecheck` | `tsc --noEmit` (TypeScript 7) |
| `just check-erasable [paths]` | Fails on syntax Node type stripping rejects (enum, parameter properties...) |
| `just check-pins` | `package.json` pins match `deno.jsonc` |
| `just node-audit` | `npm audit` (prod, high) + registry signatures |
| `just test-unit` / `just test '<glob>'` | Unit tests / one file (still run by Deno today) |
| `just serve-node`, `api-node <cmd>`, `migrate-node` | Run on Node (the default `serve` and `api` recipes still use Deno until the switch; `migrate` uses Deno if installed, else Node, as in the Node image) |

Node toolchain: `nix develop .#api-node`. Image: `docker/api-node/Dockerfile`.

## Development Notes

- NixOS users: Add `DOCKER_SOCK=/run/user/1000/docker.sock` to `api/.env`
- `just seed` creates the test accounts (`src/db/seeds/users.ts`); e2e logins come from `APIE2E_AUTH_*`
- `just fake-generate --seed 42 --scale small|medium|large [--reset] [--dex]`: fully fictitious, deterministic dataset (`src/db/fake/`, see `api/README.md`); APP_ENV allow list (local, test, dev, pentest, recette), refused with NODE_ENV=production and on non-local hosts; seeds and fake data are not in the Node image
- Keep test databases with `APP_POSTGRES_KEEP_TEST_DATABASES=true`, then clean with `just drop_test_databases`
- Pre-commit: Talisman for secret detection configured in `.talismanrc`. Run `pre-commit install` when hook not found.
