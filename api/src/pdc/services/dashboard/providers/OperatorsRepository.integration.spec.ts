import { after as afterAll, before as beforeAll, describe, it } from "node:test";
import { assertRejects } from "#/lib/test/assert.ts";
import { NotFoundException } from "#/ilos/common/index.ts";
import { type DenoDbContext, makeDenoDbBeforeAfter } from "#/pdc/providers/test/index.ts";
import { OperatorsRepository } from "./OperatorsRepository.ts";

describe("OperatorsRepository (siret et suppression)", () => {
  let db: DenoDbContext;
  let repository: OperatorsRepository;
  const { before, after } = makeDenoDbBeforeAfter();

  beforeAll(async () => {
    db = await before();
    repository = new OperatorsRepository(db.connection);
  });

  afterAll(async () => {
    await after(db);
  });

  it("autorise plusieurs opérateurs avec le même SIRET", async () => {
    await repository.createOperator({ name: "A", siret: "11111111111111" });
    const { id } = await repository.createOperator({ name: "B", siret: "11111111111111" });
    await repository.updateOperator({ id, name: "B2", siret: "11111111111111" });
  });

  it("updateOperator refuse un opérateur supprimé", async () => {
    const { id } = await repository.createOperator({ name: "C", siret: "44444444444444" });
    await repository.deleteOperator({ id });
    await assertRejects(
      () => repository.updateOperator({ id, name: "C2", siret: "44444444444444" }),
      NotFoundException,
    );
  });
});
