import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { HookRegistry } from "#/ilos/core/container/index.ts";
import type { ServiceContainerInterface } from "#/ilos/common/index.ts";
import { SessionRepository } from "./SessionRepository.ts";

describe("SessionRepository lifecycle", () => {
  const config = { get: () => "redis://127.0.0.1:1" } as unknown as ConstructorParameters<typeof SessionRepository>[0];

  it("liste vide : aucune connexion Redis ouverte", async () => {
    const repository = new SessionRepository(config);
    assert.deepStrictEqual(await repository.destroyByUsers([]), 0);
    // deno-lint-ignore no-explicit-any
    assert.deepStrictEqual((repository as any).client, null);
  });

  it("le destroy du conteneur ferme la connexion Redis", async () => {
    const repository = new SessionRepository(config);
    let quit = 0;
    // deno-lint-ignore no-explicit-any
    (repository as any).client = { quit: () => (quit++, Promise.resolve()) };

    // Même enregistrement que l'extension `providers` : hook sur le prototype, instance résolue par le conteneur.
    const registry = new HookRegistry<{ destroy(): Promise<void> }>("destroy");
    registry.register(SessionRepository.prototype, SessionRepository);
    const container = {
      getContainer: () => ({ get: () => repository }),
    } as unknown as ServiceContainerInterface;
    await registry.dispatch(container);

    assert.deepStrictEqual(quit, 1);
    // deno-lint-ignore no-explicit-any
    assert.deepStrictEqual((repository as any).client, null);
  });
});
