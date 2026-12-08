import { assertEquals } from "dep:assert";
import { describe, it } from "dep:testing-bdd";
import { getPermissions } from "./permissions.ts";

describe("permissions", () => {
  it("grants export.process to datalake.worker", () => {
    assertEquals(getPermissions("datalake.worker").includes("datalake.export.process"), true);
  });

  it("datalake.worker is least-privilege: only export.process, no common.* inheritance", () => {
    const perms = getPermissions("datalake.worker");
    assertEquals(perms, ["datalake.export.process"]);
    assertEquals(perms.some((p) => p.startsWith("common.")), false);
  });

  it("human roles still inherit the common permission set", () => {
    const perms = getPermissions("operator.admin");
    assertEquals(perms.some((p) => p.startsWith("common.")), true);
  });

  it("grants registry.user.manageScopes to registry.admin only", () => {
    assertEquals(getPermissions("registry.admin").includes("registry.user.manageScopes"), true);
  });

  it("opens external campaigns to the operator API key, except validation", () => {
    const perms = getPermissions("operator.application");
    for (const action of ["list", "create", "update", "delete"]) {
      assertEquals(perms.includes(`operator.external_campaign.${action}`), true);
    }
    for (const action of ["validate", "reject", "publish"]) {
      assertEquals(perms.some((p) => p.endsWith(`external_campaign.${action}`)), false);
    }
  });

  it("opens the territory search to the roles that can create a campaign", () => {
    assertEquals(getPermissions("operator.application").includes("operator.external_campaign.territories"), true);
    assertEquals(getPermissions("operator.admin").includes("operator.external_campaign.territories"), true);
    assertEquals(getPermissions("territory.admin").includes("territory.external_campaign.territories"), true);
    assertEquals(getPermissions("registry.admin").includes("registry.external_campaign.territories"), true);
    assertEquals(getPermissions("operator.user").some((p) => p.endsWith("external_campaign.territories")), false);
  });

  it("reserves external campaign validation, refusal and publication to registry.admin", () => {
    for (const action of ["validate", "reject", "publish"]) {
      assertEquals(getPermissions("registry.admin").includes(`registry.external_campaign.${action}`), true);
      for (const role of ["registry.user", "operator.admin", "territory.admin"]) {
        assertEquals(getPermissions(role).some((p) => p.endsWith(`external_campaign.${action}`)), false);
      }
    }
  });

  it("denies manageScopes to territory.admin and operator.admin", () => {
    assertEquals(getPermissions("territory.admin").some((p) => p.endsWith("user.manageScopes")), false);
    assertEquals(getPermissions("operator.admin").some((p) => p.endsWith("user.manageScopes")), false);
  });

  it("reserves the company lookup to registry.admin", () => {
    assertEquals(getPermissions("registry.admin").includes("registry.company.fetch"), true);
    for (const role of ["registry.user", "operator.admin", "operator.application", "territory.admin", "anonymous"]) {
      assertEquals(getPermissions(role).some((p) => p.endsWith("company.fetch")), false);
    }
  });
});
