import { createSchema, digitsUpTo, text, workshare } from "./rules.js";

// Déclarations « Je certifie que… » : toutes obligatoires, non reportées sur le PDF.
export const CERTIFICATION_IDS = Array.from({ length: 8 }, (_, i) => `checkbox_${i + 4}`);

const ok = () => null;
const days = digitsUpTo(365, "Le nombre de jours ne peut dépasser 365");

export const { FIELDS, validateField, validate } = createSchema({
  name: text("Les prénom et nom sont requis", 51, "Les prénom et nom ne peuvent dépasser 51 caractères"),
  ministry: text("L'employeur est requis", 120, "L'employeur ne peut dépasser 120 caractères"),
  rank: text("Le poste est requis", 51, "Le poste ne peut dépasser 51 caractères"),
  workshare,
  year: ok,
  mobility: ok,
  // Un reliquat saisi avant de repasser sur « Non » est ignoré (le champ est masqué).
  mobility_date: (value, values = {}) => {
    if (values.mobility === "no") return null;
    if (value && !/^\d{2}\/\d{2}\/\d{4}$/.test(value)) return "Format attendu : JJ/MM/AAAA";
    return value?.trim() ? null : "La date est requise";
  },
  days: (value) => (value ? days(value) : "Le nombre de jours est requis"),
  home_address: text("L'adresse du domicile est requise", 256, "L'adresse ne peut dépasser 256 caractères"),
  work_address: text("Le lieu de travail est requis", 256, "Le lieu de travail ne peut dépasser 256 caractères"),
  certifications: (value = []) =>
    CERTIFICATION_IDS.every((id) => value.includes(id)) ? null : "Vous devez certifier l'ensemble des déclarations",
  location: text("La commune de génération est requise", 128, "La commune de génération ne peut dépasser 128 caractères"),
});
