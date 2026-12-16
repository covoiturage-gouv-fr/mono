import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { getPermissions } from "./permissions.ts";

// Permissions de chaque rôle connu, figées : toute évolution de la matrice doit être volontaire.
const EXPECTED_PERMISSIONS: Record<string, string[]> = {
  "territory.user": [
    "common.company.find",
    "common.export.cancel",
    "common.export.create",
    "common.export.download",
    "common.export.list",
    "common.export.read",
    "common.export.status",
    "common.honor.save",
    "common.honor.stats",
    "common.observatory.stats",
    "common.operator.find",
    "common.operator.list",
    "common.policy.list",
    "common.policy.list.templates",
    "common.territory.list",
    "common.user.find",
    "common.user.update",
    "territory.external_campaign.list",
    "territory.policy.find",
    "territory.policy.list",
  ],
  "territory.admin": [
    "common.company.find",
    "common.export.cancel",
    "common.export.create",
    "common.export.download",
    "common.export.list",
    "common.export.read",
    "common.export.status",
    "common.honor.save",
    "common.honor.stats",
    "common.observatory.stats",
    "common.operator.find",
    "common.operator.list",
    "common.policy.list",
    "common.policy.list.templates",
    "common.territory.list",
    "common.user.find",
    "common.user.update",
    "territory.apdf.list",
    "territory.external_campaign.create",
    "territory.external_campaign.delete",
    "territory.external_campaign.list",
    "territory.external_campaign.territories",
    "territory.external_campaign.update",
    "territory.policy.create",
    "territory.policy.find",
    "territory.policy.list",
    "territory.policy.patch",
    "territory.user.create",
    "territory.user.delete",
    "territory.user.find",
    "territory.user.list",
    "territory.user.sendEmail",
    "territory.user.update",
  ],
  "territory.demo": [
    "common.company.find",
    "common.export.cancel",
    "common.export.create",
    "common.export.download",
    "common.export.list",
    "common.export.read",
    "common.export.status",
    "common.honor.save",
    "common.honor.stats",
    "common.observatory.stats",
    "common.operator.find",
    "common.operator.list",
    "common.policy.list",
    "common.policy.list.templates",
    "common.territory.list",
    "common.user.find",
    "common.user.update",
  ],
  "operator.user": [
    "common.company.find",
    "common.export.cancel",
    "common.export.create",
    "common.export.download",
    "common.export.list",
    "common.export.read",
    "common.export.status",
    "common.honor.save",
    "common.honor.stats",
    "common.observatory.stats",
    "common.operator.find",
    "common.operator.list",
    "common.policy.list",
    "common.policy.list.templates",
    "common.territory.list",
    "common.user.find",
    "common.user.update",
    "operator.acquisition.status",
    "operator.apdf.list",
    "operator.external_campaign.list",
    "operator.operator.find",
    "operator.policy.find",
  ],
  "operator.admin": [
    "common.company.find",
    "common.export.cancel",
    "common.export.create",
    "common.export.download",
    "common.export.list",
    "common.export.read",
    "common.export.status",
    "common.honor.save",
    "common.honor.stats",
    "common.observatory.stats",
    "common.operator.find",
    "common.operator.list",
    "common.policy.list",
    "common.policy.list.templates",
    "common.territory.list",
    "common.user.find",
    "common.user.update",
    "operator.acquisition.cancel",
    "operator.acquisition.create",
    "operator.acquisition.status",
    "operator.apdf.list",
    "operator.credentials.create",
    "operator.credentials.delete",
    "operator.credentials.read",
    "operator.external_campaign.create",
    "operator.external_campaign.delete",
    "operator.external_campaign.list",
    "operator.external_campaign.territories",
    "operator.external_campaign.update",
    "operator.operator.find",
    "operator.operator.patchContacts",
    "operator.operator.patchThumbnail",
    "operator.operator.update",
    "operator.policy.find",
    "operator.user.create",
    "operator.user.delete",
    "operator.user.find",
    "operator.user.list",
    "operator.user.sendEmail",
    "operator.user.update",
  ],
  "operator.application": [
    "common.company.find",
    "common.export.cancel",
    "common.export.create",
    "common.export.download",
    "common.export.list",
    "common.export.read",
    "common.export.status",
    "common.honor.save",
    "common.honor.stats",
    "common.observatory.stats",
    "common.operator.find",
    "common.operator.list",
    "common.policy.list",
    "common.policy.list.templates",
    "common.territory.list",
    "common.user.find",
    "common.user.update",
    "operator.access_token.create",
    "operator.acquisition.cancel",
    "operator.acquisition.create",
    "operator.acquisition.status",
    "operator.external_campaign.create",
    "operator.external_campaign.delete",
    "operator.external_campaign.list",
    "operator.external_campaign.territories",
    "operator.external_campaign.update",
  ],
  "registry.user": [
    "common.company.find",
    "common.export.cancel",
    "common.export.create",
    "common.export.download",
    "common.export.list",
    "common.export.read",
    "common.export.status",
    "common.honor.save",
    "common.honor.stats",
    "common.observatory.stats",
    "common.operator.find",
    "common.operator.list",
    "common.policy.list",
    "common.policy.list.templates",
    "common.territory.list",
    "common.user.find",
    "common.user.update",
    "registry.external_campaign.list",
    "registry.policy.find",
    "registry.policy.list",
    "registry.user.list",
  ],
  "registry.admin": [
    "common.company.find",
    "common.export.cancel",
    "common.export.create",
    "common.export.download",
    "common.export.list",
    "common.export.read",
    "common.export.status",
    "common.honor.save",
    "common.honor.stats",
    "common.observatory.stats",
    "common.operator.find",
    "common.operator.list",
    "common.policy.list",
    "common.policy.list.templates",
    "common.territory.list",
    "common.user.find",
    "common.user.update",
    "registry.apdf.export",
    "registry.apdf.list",
    "registry.apdf.listCurrentMonth",
    "registry.company.fetch",
    "registry.credentials.create",
    "registry.credentials.delete",
    "registry.credentials.read",
    "registry.external_campaign.create",
    "registry.external_campaign.delete",
    "registry.external_campaign.list",
    "registry.external_campaign.publish",
    "registry.external_campaign.reject",
    "registry.external_campaign.territories",
    "registry.external_campaign.update",
    "registry.external_campaign.validate",
    "registry.operator.create",
    "registry.operator.delete",
    "registry.operator.find",
    "registry.operator.patchContacts",
    "registry.operator.patchThumbnail",
    "registry.operator.update",
    "registry.policy.create",
    "registry.policy.find",
    "registry.policy.list",
    "registry.policy.patch",
    "registry.territory.create",
    "registry.territory.delete",
    "registry.user.create",
    "registry.user.delete",
    "registry.user.find",
    "registry.user.list",
    "registry.user.manageScopes",
    "registry.user.sendEmail",
    "registry.user.update",
  ],
  "datalake.worker": [
    "datalake.export.process",
  ],
};

describe("permissions", () => {
  it("grants export.process to datalake.worker", () => {
    assert.deepStrictEqual(getPermissions("datalake.worker").includes("datalake.export.process"), true);
  });

  it("datalake.worker is least-privilege: only export.process, no common.* inheritance", () => {
    const perms = getPermissions("datalake.worker");
    assert.deepStrictEqual(perms, ["datalake.export.process"]);
    assert.deepStrictEqual(perms.some((p) => p.startsWith("common.")), false);
  });

  it("human roles still inherit the common permission set", () => {
    const perms = getPermissions("operator.admin");
    assert.deepStrictEqual(perms.some((p) => p.startsWith("common.")), true);
  });

  it("grants registry.user.manageScopes to registry.admin only", () => {
    assert.deepStrictEqual(getPermissions("registry.admin").includes("registry.user.manageScopes"), true);
  });

  it("opens external campaigns to the operator API key, except validation", () => {
    const perms = getPermissions("operator.application");
    for (const action of ["list", "create", "update", "delete"]) {
      assert.deepStrictEqual(perms.includes(`operator.external_campaign.${action}`), true);
    }
    for (const action of ["validate", "reject", "publish"]) {
      assert.deepStrictEqual(perms.some((p) => p.endsWith(`external_campaign.${action}`)), false);
    }
  });

  it("opens the territory search to the roles that can create a campaign", () => {
    assert.deepStrictEqual(
      getPermissions("operator.application").includes("operator.external_campaign.territories"),
      true,
    );
    assert.deepStrictEqual(getPermissions("operator.admin").includes("operator.external_campaign.territories"), true);
    assert.deepStrictEqual(getPermissions("territory.admin").includes("territory.external_campaign.territories"), true);
    assert.deepStrictEqual(getPermissions("registry.admin").includes("registry.external_campaign.territories"), true);
    assert.deepStrictEqual(
      getPermissions("operator.user").some((p) => p.endsWith("external_campaign.territories")),
      false,
    );
  });

  it("reserves external campaign validation, refusal and publication to registry.admin", () => {
    for (const action of ["validate", "reject", "publish"]) {
      assert.deepStrictEqual(getPermissions("registry.admin").includes(`registry.external_campaign.${action}`), true);
      for (const role of ["registry.user", "operator.admin", "territory.admin"]) {
        assert.deepStrictEqual(getPermissions(role).some((p) => p.endsWith(`external_campaign.${action}`)), false);
      }
    }
  });

  it("denies manageScopes to territory.admin and operator.admin", () => {
    assert.deepStrictEqual(getPermissions("territory.admin").some((p) => p.endsWith("user.manageScopes")), false);
    assert.deepStrictEqual(getPermissions("operator.admin").some((p) => p.endsWith("user.manageScopes")), false);
  });

  it("reserves the company lookup to registry.admin", () => {
    assert.deepStrictEqual(getPermissions("registry.admin").includes("registry.company.fetch"), true);
    for (const role of ["registry.user", "operator.admin", "operator.application", "territory.admin", "anonymous"]) {
      assert.deepStrictEqual(getPermissions(role).some((p) => p.endsWith("company.fetch")), false);
    }
  });

  it("fige les permissions de chaque rôle connu", () => {
    for (const [role, expected] of Object.entries(EXPECTED_PERMISSIONS)) {
      assert.deepStrictEqual([...getPermissions(role)].sort(), expected, role);
    }
  });

  it("territory.user et operator.user ne listent pas les utilisateurs", () => {
    for (const role of ["territory.user", "operator.user"]) {
      assert.deepStrictEqual(getPermissions(role).some((p) => p.endsWith("user.list")), false, role);
    }
  });

  it("territory.demo ne détient que les permissions common", () => {
    const perms = getPermissions("territory.demo");
    assert.deepStrictEqual(perms.length > 0, true);
    assert.deepStrictEqual(perms.every((p) => p.startsWith("common.")), true);
  });

  it("un rôle inconnu n'obtient aucune permission", () => {
    for (const role of ["anonymous", "application.admin", "inconnu", "", "constructor", "common"]) {
      assert.deepStrictEqual(getPermissions(role), [], role);
    }
  });
});
