import { createSchema, digitsUpTo, text, workshare } from "./rules.js";

const optional = (rule) => (value) => (value ? rule(value) : null);

export const { FIELDS, validateField, validate } = createSchema({
  name: text("Le prénom est requis", 128, "Le prénom ne peut dépasser 128 caractères"),
  address: text("L'adresse du domicile est requise", 256, "L'adresse ne peut dépasser 256 caractères"),
  // 255 : limite du schéma de l'API (/honor)
  employer: text("Le nom de l'employeur est requis", 255, "Le nom de l'employeur ne peut dépasser 255 caractères"),
  workshare,
  distance: optional(digitsUpTo(100000, "La distance ne peut dépasser 100000 km")),
  days: optional(digitsUpTo(365, "Le nombre de jours ne peut dépasser 365")),
  location: text("La commune est requise", 128, "La commune ne peut dépasser 128 caractères"),
});
