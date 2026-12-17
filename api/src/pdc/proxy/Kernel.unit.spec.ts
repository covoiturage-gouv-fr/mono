import assert from "node:assert/strict";
import { describe, it } from "node:test";
import process from "node:process";
import { identifierList } from "#/ilos/cli/constants.ts";
import {
  injectTokens,
  type NewableType,
  proxy,
  readHandlerMeta,
  readIlos,
  router,
  type ServiceContainerInterface,
} from "#/ilos/common/index.ts";
import { handlerListIdentifier } from "#/ilos/core/constants.ts";
import { Container } from "#/ilos/core/container/Container.ts";

const meta = (ctor: object, key: string) => readIlos(ctor, key);
const middlewaresOf = (h: object) => readHandlerMeta(h).middlewares ?? [];

// Placeholders for the config read at import time; values are never used to connect.
const requiredEnv = {
  APP_SESSION_SECRET: "x",
  APP_MAIL_SMTP_URL: "smtp://localhost",
  APP_ROUTECACHE_AUTHTOKEN: "x",
  DEX_GRPC_HOST: "localhost:5557",
  DEX_CLIENT_ID: "x",
  DEX_CLIENT_SECRET: "x",
  DEX_BASE_URL: "http://localhost",
  PROCONNECT_CLIENT_ID: "x",
  PROCONNECT_CLIENT_SECRET: "x",
  PROCONNECT_BASE_URL: "http://localhost",
  AWS_ENDPOINT: "http://localhost",
  AWS_REGION: "x",
  NODE_ENV: "test",
  APP_POSTGRES_INSECURE: "true",
};
const hostlessUrls = {
  APP_POSTGRES_URL: "postgres://user:pass@localhost:5432/db",
  APP_REDIS_URL: "redis://localhost:6379",
};

// Resolution only: register() binds everything, init() would open the connections.
describe("Kernel boot smoke", () => {
  it("resolves every handler, middleware, router and command of the application", async () => {
    const saved = new Map<string, string | undefined>();
    const setEnv = (k: string, v: string) => {
      saved.set(k, process.env[k]);
      process.env[k] = v;
    };
    for (const [k, v] of Object.entries(requiredEnv)) {
      if (process.env[k] === undefined) setEnv(k, v);
    }
    for (const [k, v] of Object.entries(hostlessUrls)) {
      if (!URL.parse(process.env[k] ?? "")?.hostname) setEnv(k, v);
    }
    try {
      await smoke();
    } finally {
      for (const [k, v] of saved) {
        if (v === undefined) delete process.env[k];
        else process.env[k] = v;
      }
    }
  });
});

async function smoke() {
  // Records every class the container builds, to check its inject list against its constructor.
  const built = new Set<NewableType<unknown>>();
  const proto = Container.prototype as unknown as { instantiate: (ctor: NewableType<unknown>) => unknown };
  const instantiate = proto.instantiate;
  proto.instantiate = function (ctor) {
    built.add(ctor);
    return instantiate.call(this, ctor);
  };
  try {
    await resolveAll();
  } finally {
    proto.instantiate = instantiate;
  }
  const mismatches = [...built]
    .filter((ctor) => injectTokens(ctor).length !== ctor.length)
    .map((ctor) => `${ctor.name}: inject ${injectTokens(ctor).length}, constructor ${ctor.length}`);
  assert.deepStrictEqual(mismatches, []);
  assert(built.size > 100, `only ${built.size} classes built`);
}

async function resolveAll() {
  const { Kernel } = await import("./Kernel.ts");
  const kernel = new Kernel();
  await kernel.register();
  const root = kernel.getContainer();
  root.bind(proxy).toConstantValue({ get() {}, post() {}, put() {}, patch() {}, delete() {}, use() {} });

  let handlers = 0;
  let routers = 0;
  const visit = (sp: ServiceContainerInterface) => {
    const container = sp.getContainer();
    for (const h of (meta(sp.constructor, "handlers") ?? []) as NewableType<unknown>[]) {
      assert(container.get(h), h.name);
      for (const m of middlewaresOf(h)) {
        assert(container.get(typeof m === "string" ? m : m[0]), `${h.name} middleware ${m}`);
      }
      handlers += 1;
    }
    if (container.isBound(router) && sp !== kernel) {
      assert(container.resolve(container.get(router)));
      routers += 1;
    }
    for (const child of (meta(sp.constructor, "children") ?? []) as NewableType<ServiceContainerInterface>[]) {
      visit(container.get(child));
    }
  };
  visit(kernel);

  assert.deepStrictEqual(handlers, root.getAll(handlerListIdentifier).length);
  assert(handlers > 50, `only ${handlers} handlers`);
  assert.deepStrictEqual(routers, 1);
  const commands = await root.getAllAsync<() => { call: unknown }>(identifierList);
  for (const getCommand of commands) {
    assert(typeof getCommand().call === "function");
  }
  assert(commands.length > 5, `only ${commands.length} commands`);
}
