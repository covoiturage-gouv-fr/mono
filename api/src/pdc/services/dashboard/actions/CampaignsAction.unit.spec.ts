import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { assertRejects } from "@/lib/test/assert.ts";
import { ForbiddenException } from "@/ilos/common/index.ts";
import { CampaignsAction } from "./CampaignsAction.ts";

function setup() {
  const received: unknown[] = [];
  const repository = {
    getCampaigns: (params: unknown) => {
      received.push(params);
      return Promise.resolve([]);
    },
  };
  // deno-lint-ignore no-explicit-any
  return { received, action: new CampaignsAction(repository as any) };
}

const asUser = (user: Record<string, unknown>) => ({ channel: { service: "proxy" }, call: { user } });

describe("CampaignsAction (dashboard)", () => {
  it("laisse passer un appelant rattaché à un territoire ou à un opérateur", async () => {
    const { action, received } = setup();
    await action.handle({ territory_id: 1 }, asUser({ territory_id: 1, role: "territory.user" }));
    await action.handle({ operator_id: 2 }, asUser({ operator_id: 2, role: "operator.user" }));
    assert.deepStrictEqual(received.length, 2);
  });

  it("laisse passer un compte registry sans périmètre", async () => {
    const { action, received } = setup();
    await action.handle({}, asUser({ role: "registry.user" }));
    assert.deepStrictEqual(received.length, 1);
  });

  it("refuse un appelant sans périmètre en session, même si le corps en désigne un", async () => {
    const { action, received } = setup();
    await assertRejects(
      () => action.handle({ territory_id: 1 }, asUser({ role: "territory.user", territory_id: null })),
      ForbiddenException,
    );
    await assertRejects(() => action.handle({}, asUser({ role: "operator.admin" })), ForbiddenException);
    assert.deepStrictEqual(received, []);
  });

  it("refuse un appel sans utilisateur", async () => {
    const { action } = setup();
    await assertRejects(() => action.handle({}, { channel: { service: "proxy" } }), ForbiddenException);
  });
});
