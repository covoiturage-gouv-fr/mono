import { nameField } from "@/helpers/nameField";
import { userFormSchema } from "@/helpers/userForm";
import { describe, expect, it } from "vitest";

const schema = nameField("Le nom");
const message = (v: string) => schema.safeParse(v).error?.issues[0]?.message;

describe("nameField", () => {
  it("accepte un nom ordinaire, y compris avec tiret ou @ à l'intérieur", () => {
    expect(schema.safeParse("Jean-Paul").success).toBe(true);
    expect(schema.safeParse("a@b").success).toBe(true);
  });

  it.each(["=SUM(A1)", "+33", "-abc", "@cmd", "  =abc"])("refuse %j (premier caractère non blanc de formule)", (v) => {
    expect(message(v)).toBe("Ne peut pas commencer par = + - ou @");
  });

  it("garde le refus des chevrons", () => {
    expect(message("a<b>c")).toBe("Les caractères < et > ne sont pas autorisés");
  });

  it("s'applique au prénom et au nom du formulaire utilisateur", () => {
    const base = { email: "a@b.fr", role: "territory.admin", territory_id: 1 };
    for (const field of ["firstname", "lastname"]) {
      const r = userFormSchema.safeParse({ firstname: "Jean", lastname: "Dupont", ...base, [field]: "=cmd" });
      expect(r.error?.issues.some((i) => i.path[0] === field)).toBe(true);
    }
  });
});
