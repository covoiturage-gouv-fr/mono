import { define, type Failure, type object, Struct } from "#/lib/superstruct/index.ts";

// Types de base de superstruct avec des messages français, pour les DTO lus par des intégrateurs.
const required = (v: unknown) => v === undefined || v === null;
const REQUIRED = "Valeur requise";

export const frString = (min = 0, max = Infinity) =>
  define<string>("string", (v) => {
    if (required(v)) return REQUIRED;
    if (typeof v !== "string") return "Texte attendu";
    if (v.length >= min && v.length <= max) return true;
    return max === Infinity ? `Au moins ${min} caractère(s) attendu(s)` : `Entre ${min} et ${max} caractères attendus`;
  });

export const frInteger = (min: number, max: number) =>
  define<number>("integer", (v) => {
    if (required(v)) return REQUIRED;
    if (typeof v !== "number" || !Number.isInteger(v)) return "Nombre entier attendu";
    return (v >= min && v <= max) || `Doit être compris entre ${min} et ${max}`;
  });

export const frBoolean = () =>
  define<boolean>(
    "boolean",
    (v) => required(v) ? REQUIRED : typeof v === "boolean" || "Booléen attendu (true ou false)",
  );

export const frEnum = <T extends string>(values: readonly T[]) =>
  define<T>(
    "enums",
    (v) => required(v) ? REQUIRED : values.includes(v as T) || `Valeur attendue parmi : ${values.join(", ")}`,
  );

export const frArray = <T>(element: Struct<T>, min: number, max: number): Struct<T[], Struct<T>> =>
  new Struct<T[], Struct<T>>({
    type: "array",
    schema: element,
    *entries(value) {
      if (Array.isArray(value)) { for (const [i, v] of value.entries()) yield [i, v, element]; }
    },
    coercer: (value) => Array.isArray(value) ? value.slice() : value,
    validator: (v) => {
      if (required(v)) return REQUIRED;
      if (!Array.isArray(v)) return "Liste attendue";
      return (v.length >= min && v.length <= max) || `Entre ${min} et ${max} éléments attendus`;
    },
  });

const Unknown = define<never>("never", () => "Champ inconnu");
const isObject = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null;

// Refuse les clés inconnues ; `extra` ajoute des vérifications sur l'objet brut (règles croisées).
// deno-lint-ignore no-explicit-any
export function frObject<S extends Record<string, Struct<any, any>>>(
  schema: S,
  extra?: (value: Record<string, unknown>, path: unknown[]) => Iterable<Partial<Failure> & { message: string }>,
): ReturnType<typeof object<S>> {
  return new Struct({
    type: "object",
    schema,
    *entries(value) {
      if (!isObject(value)) return;
      const unknowns = new Set(Object.keys(value));
      for (const key of Object.keys(schema)) {
        unknowns.delete(key);
        yield [key, value[key], schema[key]];
      }
      for (const key of unknowns) yield [key, value[key], Unknown];
    },
    validator: (v, ctx) => {
      if (required(v)) return REQUIRED;
      if (!isObject(v) || Array.isArray(v)) return "Objet attendu";
      return extra ? [...extra(v, ctx.path)] : true;
    },
    coercer: (v) => isObject(v) ? { ...v } : v,
  }) as unknown as ReturnType<typeof object<S>>;
}
