import { z } from "zod";

// Bornes alignées sur l'API (Varchar 256) ; rognage pour refuser les blancs.
// L'API refuse aussi un premier caractère de formule tableur (= + - @).
export const nameField = (label: string) =>
  z
    .string()
    .trim()
    .min(3, { message: `${label} doit contenir au moins 3 caractères` })
    .max(256, { message: `${label} ne peut pas dépasser 256 caractères` })
    .regex(/^[^<>]*$/, { message: "Les caractères < et > ne sont pas autorisés" })
    .regex(/^(?![=+\-@])/, { message: "Ne peut pas commencer par = + - ou @" });
