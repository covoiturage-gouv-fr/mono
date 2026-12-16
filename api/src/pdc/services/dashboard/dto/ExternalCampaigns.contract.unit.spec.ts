import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { parse } from "dep:yaml";
import { readFileSync } from "node:fs";
import { type Struct, validate } from "@/lib/superstruct/index.ts";
import {
  CreateExternalCampaign,
  CROSS_RULES,
  DescriptionText,
  EXTERNAL_CAMPAIGN_STATUSES,
  LIMITS,
  OneLineText,
} from "./ExternalCampaigns.ts";

// Contrat spécification ↔ DTO : la spécification publiée (api-v3.6.yaml) doit dire ce que l'API accepte.
type Schema = {
  $ref?: string;
  allOf?: Schema[];
  properties?: Record<string, Schema>;
  required?: string[];
  description?: string;
  enum?: unknown[];
  pattern?: string;
  minimum?: number;
  maximum?: number;
  maxLength?: number;
  type?: string;
};
const spec = parse(readFileSync(new URL("../../../../../specs/api-v3.6.yaml", import.meta.url), "utf8")) as {
  components: { schemas: Record<string, Schema> };
  tags: { name: string; description: string }[];
};
const schemas = spec.components.schemas;
const payload = schemas.external_campaign_payload;
const response = schemas.external_campaign.allOf![0];

// Aplatit $ref et allOf : le plus restrictif des minimum et maximum, le dernier pattern.
const resolve = (schema: Schema): Schema =>
  [schema.$ref ? resolve(schemas[schema.$ref.split("/").pop()!]) : {}, ...(schema.allOf ?? []).map(resolve), schema]
    .reduce((acc, s) => ({
      ...acc,
      ...Object.fromEntries(Object.entries(s).filter(([k]) => !["$ref", "allOf"].includes(k))),
      minimum: Math.max(acc.minimum ?? -Infinity, s.minimum ?? -Infinity),
      maximum: Math.min(acc.maximum ?? Infinity, s.maximum ?? Infinity),
    }), {} as Schema);

const tag = spec.tags.find((t) => t.name === "Campagnes d'incitation")!;
const example = JSON.parse(/```json\n([\s\S]*?)```/.exec(tag.description)![1]);

// deno-lint-ignore no-explicit-any
const failures = (value: unknown, struct: Struct<any, any> = CreateExternalCampaign): string[] => {
  const [err] = validate(value, struct, { coerce: true });
  return err ? err.failures().map((f) => `${f.path.join(".")} : ${f.message}`) : [];
};
const failsOn = (value: unknown, field: string) => failures(value).some((f) => f.startsWith(`${field} :`));

describe("contrat spécification ↔ DTO des campagnes déclarées", () => {
  it("l'exemple de la spécification passe le DTO", () => {
    assert.deepStrictEqual(failures(example), []);
  });

  it("les clés requises sont celles du DTO, territory_label excepté (facultatif et ignoré)", () => {
    const required = payload.required!;
    assert.deepStrictEqual(required.includes("territory_label"), false);
    assert(Object.hasOwn(payload.properties!, "territory_label"));
    for (const key of Object.keys(payload.properties!)) {
      const { [key]: _, ...without } = example;
      assert.deepStrictEqual(failsOn(without, key), required.includes(key), key);
    }
    assert.deepStrictEqual(failures({ ...example, territory_label: 12 }), []);
    assert.deepStrictEqual(failures({ ...example, inconnu: 1 }), ["inconnu : Champ inconnu"]);
  });

  it("les bornes numériques de la spécification sont celles du DTO", () => {
    // Champs liés neutralisés pour n'évaluer que la borne testée.
    const neutral = {
      conducteur_montant_min_par_passager: null,
      conducteur_montant_max_par_passager: null,
      conducteur_montant_max_par_mois: null,
      trajet_distance_min: null,
      trajet_distance_max: null,
      passager_reduction_ticket: true,
      passager_eligibilite_reduction: "tous",
    };
    const bounded = Object.entries(payload.properties!)
      .map(([key, s]) => [key, resolve(s)] as const)
      .filter(([, s]) => s.type === "integer" && Number.isFinite(s.maximum));
    assert.deepStrictEqual(bounded.length, 9, "tous les champs numériques bornés");
    for (const [field, s] of bounded) {
      const { minimum: min, maximum: max } = s;
      const base = { ...example, ...neutral };
      for (const ok of [min, max]) {
        assert.deepStrictEqual(failsOn({ ...base, [field]: ok }, field), false, `${field}=${ok}`);
      }
      for (const ko of [min! - 1, max! + 1]) {
        assert.deepStrictEqual(failsOn({ ...base, [field]: ko }, field), true, `${field}=${ko}`);
      }
    }
  });

  it("les énumérations de la spécification sont celles du DTO", () => {
    const enums = Object.entries(payload.properties!)
      .map(([k, s]) => [k, resolve(s)] as const)
      .filter(([, s]) => s.enum);
    assert(enums.length >= 4);
    // Gratuité et réduction cochées : les éligibilités sont alors des valeurs attendues.
    const base = { ...example, passager_gratuite: true, passager_reduction_ticket: true };
    for (const [field, s] of enums) {
      for (const value of s.enum!.filter((v) => v !== null)) {
        assert.deepStrictEqual(failsOn({ ...base, [field]: value }, field), false, `${field}=${value}`);
      }
      assert.deepStrictEqual(failsOn({ ...base, [field]: "inconnu" }, field), true, field);
    }
    assert.deepStrictEqual(response.properties!.status.enum, [...EXTERNAL_CAMPAIGN_STATUSES]);
  });

  it("les motifs de refus sont limités comme dans la spécification", () => {
    assert.deepStrictEqual(response.properties!.rejection_reason.maxLength, LIMITS.motifRefus);
  });

  describe("patterns", () => {
    const chars = [...Array(0x250).keys()].map((c) => String.fromCodePoint(c))
      .concat([..."’“”„″…–—€  ​ ", "\u{1F600}"]);
    // Texte de contrôle autour de chaque caractère : le DTO accepte si et seulement si le pattern de la spécification le fait,
    // sur les caractères que la normalisation laisse intacts.
    const agree = (specPattern: string, accepts: (v: string) => boolean, normalized: string) => {
      const re = new RegExp(specPattern, "u");
      for (const c of chars) {
        if (normalized.includes(c)) continue;
        const sample = `a${c}b`;
        assert.deepStrictEqual(accepts(sample), re.test(sample), JSON.stringify(sample));
      }
      for (const first of ["-", "=", "+", "@", "a", "_"]) {
        assert.deepStrictEqual(accepts(`${first}b`), re.test(`${first}b`), `premier caractère ${first}`);
      }
    };
    // deno-lint-ignore no-explicit-any
    const ok = (struct: Struct<any, any>) => (v: string) => failures(v, struct).length === 0;

    it("libellés d'une ligne", () => {
      const pattern = resolve(schemas.external_campaign_label).pattern!;
      // Normalisés avant validation : espaces insécables, retours à la ligne (rejetés), guillemets, tirets, ellipse, NFC.
      agree(pattern, ok(OneLineText(256)), "’“”„″…–—  \n\t\r");
    });

    it("textes libres", () => {
      const pattern = resolve(schemas.external_campaign_text).pattern!;
      agree(pattern, ok(DescriptionText), "’“”„″…–—  \r\t");
    });

    it("code territoire (avant mise en majuscules)", () => {
      const re = new RegExp(resolve(payload.properties!.territory_code).pattern!);
      const codes = [
        "",
        "2a004",
        "2A004",
        "ABC",
        "12345678901234567890",
        "123456789012345678901",
        "12 3",
        "é",
        "００１",
      ];
      for (const code of codes) {
        const own = failures({ ...example, territory_code: code }).some((f) =>
          f.startsWith("territory_code : Lettres") || f.startsWith("territory_code : Entre")
        );
        assert.deepStrictEqual(!own, re.test(code), JSON.stringify(code));
      }
    });
  });

  it("chaque règle croisée du DTO est documentée, et seulement elles", () => {
    const documented = new Set(
      [...payload.description!.matchAll(/\(`(\w+)` : `([^`]+)`\)/g)].map((m) => `${m[1]} : ${m[2]}`),
    );
    const implemented = new Set(Object.values(CROSS_RULES).map(([field, message]) => `${field} : ${message}`));
    assert.deepStrictEqual(documented, implemented);
  });
});
