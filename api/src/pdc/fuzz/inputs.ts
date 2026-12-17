import "./env.ts";
import { ConfigInterfaceResolver, type NewableType, readHandlerMeta, readIlos } from "#/ilos/common/index.ts";
import type { RouteParams, ServiceContainerInterface } from "#/ilos/common/index.ts";
import { AjvValidator } from "#/pdc/providers/validator/AjvValidator.ts";
import { ValidatorExtension } from "#/pdc/providers/validator/ValidatorExtension.ts";
import { macroKeyword } from "#/pdc/providers/validator/keywords/macroKeyword.ts";
import { Struct } from "superstruct";

export type AjvTarget = { action: string; alias: string; apiRoute?: RouteParams; version?: "v3_5" };
export type StructTarget = { action: string; struct: Struct<unknown>; apiRoute?: RouteParams };

export type Inputs = {
  bindings: [string, Record<string, unknown>][];
  ajv: AjvTarget[];
  structs: StructTarget[];
};

// Toutes les surfaces validées : schémas ajv enregistrés et structs superstruct des handlers du noyau HTTP.
export async function discoverInputs(): Promise<Inputs> {
  const { Kernel } = await import("#/pdc/proxy/Kernel.ts");
  const providers = readIlos<NewableType<ServiceContainerInterface>[]>(Kernel, "children") ?? [];
  const out: Inputs = { bindings: [], ajv: [], structs: [] };
  for (const sp of providers) {
    out.bindings.push(...(readIlos<[string, Record<string, unknown>][]>(sp, "validator") ?? []));
    for (const h of readIlos<NewableType<unknown>[]>(sp, "handlers") ?? []) {
      const meta = readHandlerMeta(h);
      const action = `${meta.service}:${meta.method}`;
      for (const m of meta.middlewares ?? []) {
        if (!Array.isArray(m)) continue;
        const [name, arg] = m as [string, unknown];
        if (name === "validate" && typeof arg === "string") {
          out.ajv.push({ action, alias: arg, apiRoute: meta.apiRoute });
        }
        if (name === "validate" && arg instanceof Struct) {
          out.structs.push({ action, struct: arg, apiRoute: meta.apiRoute });
        }
        if (name === "validate.versioned") {
          const { default: d, v3_5 } = arg as { default: string; v3_5: string };
          out.ajv.push({ action, alias: d, apiRoute: meta.apiRoute }, {
            action,
            alias: v3_5,
            apiRoute: meta.apiRoute,
            version: "v3_5",
          });
        }
      }
    }
  }
  return out;
}

// Validateur réel, mots-clés et formats enregistrés par l'extension de production.
export async function bootValidator(bindings: Inputs["bindings"]): Promise<AjvValidator> {
  const config = { get: (_k: string, fallback?: unknown) => fallback } as unknown as ConfigInterfaceResolver;
  const validator = new AjvValidator(config);
  validator.boot();
  const extension = new ValidatorExtension({ validators: bindings });
  await extension.init({ getContainer: () => ({ get: () => validator }) } as unknown as ServiceContainerInterface);
  return validator;
}

export const macro = (name: string): Record<string, unknown> =>
  (macroKeyword as unknown as { macro: (s: string) => Record<string, unknown> }).macro(name);

export function schemaOf(bindings: Inputs["bindings"], alias: string): Record<string, unknown> {
  const found = bindings.find(([name]) => name === alias);
  if (!found) throw new Error(`schema ${alias} introuvable`);
  return found[1];
}
