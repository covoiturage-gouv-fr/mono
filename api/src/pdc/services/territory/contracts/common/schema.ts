import { contacts } from "@/shared/common/schemas/contacts.ts";
import { TerritoryCodeEnum } from "./interfaces/TerritoryCodeInterface.ts";

export const territoryCodeSchema = {
  type: "object",
  propertyNames: {
    enum: [...Object.values(TerritoryCodeEnum)],
  },
  additionalProperties: {
    type: "array",
    items: { type: "string" },
  },
};

export function schema(alias: string) {
  return {
    $id: alias,
    type: "object",
    required: ["company_id", "name", "selector"],
    additionalProperties: true,
    properties: {
      contacts,
      company_id: { macro: "serial" },
      address: {
        type: "object",
        required: ["city", "country", "postcode", "street"],
        additionalProperties: false,
        properties: {
          city: { type: "string" },
          country: { type: "string" },
          postcode: { type: "string" },
          street: { type: "string" },
          cedex: { type: "string" },
        },
      },
      selector: territoryCodeSchema,
      // Pas de macro varchar : son mot-clé sanitize nettoie en silence au lieu de refuser.
      name: {
        type: "string",
        minLength: 1,
        maxLength: 256,
        pattern: "^(?!\\s*[=+\\-@])(?=[\\s\\S]*\\S)[^<>\\u0000-\\u001f\\u007f]*$",
        errorMessage: { pattern: "Nom invalide : ni < >, ni signe =, +, -, @ en tête, ni nom vide" },
      },
    },
  };
}
