import {
  extension,
  type InitHookInterface,
  type RegisterHookInterface,
  type ServiceContainerInterface,
  ValidatorInterfaceResolver,
} from "../../../ilos/common/index.ts";
import { AjvValidator } from "./AjvValidator.ts";

import { bicCustomFormat } from "./formats/bicCustomFormat.ts";
import { countryCustomFormat } from "./formats/countryCustomFormat.ts";
import { departmentCustomFormat } from "./formats/departmentCustomFormat.ts";
import { euVatCustomFormat } from "./formats/euVatCustomFormat.ts";
import { ibanCustomFormat } from "./formats/ibanCustomFormat.ts";
import { inseeCustomFormat } from "./formats/inseeCustomFormat.ts";
import { nafCustomFormat } from "./formats/nafCustomFormat.ts";
import { nicCustomFormat } from "./formats/nicCustomFormat.ts";
import { objectidCustomFormat } from "./formats/objectidCustomFormat.ts";
import { phoneCustomFormat } from "./formats/phoneCustomFormat.ts";
import { phonetruncCustomFormat } from "./formats/phonetruncCustomFormat.ts";
import { postcodeCustomFormat } from "./formats/postcodeCustomFormat.ts";
import { rnaCustomFormat } from "./formats/rnaCustomFormat.ts";
import { sirenCustomFormat } from "./formats/sirenCustomFormat.ts";
import { siretCustomFormat } from "./formats/siretCustomFormat.ts";
import { coordinatesKeyword } from "./keywords/coordinatesKeyword.ts";

import { castKeyword } from "./keywords/castKeyword.ts";
import { macroKeyword } from "./keywords/macroKeyword.ts";
import { sanitizeKeyword } from "./keywords/sanitizeKeyword.ts";

export class ValidatorExtension implements RegisterHookInterface, InitHookInterface {
  static readonly ilos = extension({
    name: "validator",
    autoload: true,
    override: true,
  });

  protected validators: [string, unknown][] = [];
  protected keywords: unknown[] = [];

  constructor(
    config:
      | [string, unknown][]
      | {
        validators?: [string, unknown][];
        keywords?: unknown[];
      },
  ) {
    if (Array.isArray(config)) {
      this.validators = config;
    } else {
      this.validators = config?.validators || [];
      this.keywords = config?.keywords || [];
    }
  }

  async register(serviceContainer: ServiceContainerInterface) {
    const container = serviceContainer.getContainer();
    if (!container.isBound(ValidatorInterfaceResolver)) {
      container.bind(ValidatorInterfaceResolver).to(AjvValidator);
    }
  }

  async init(serviceContainer: ServiceContainerInterface): Promise<void> {
    const validator = serviceContainer.getContainer().get(
      ValidatorInterfaceResolver,
    );

    // register string formats
    validator.registerCustomKeyword({
      name: "bic",
      type: "format",
      definition: bicCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "country",
      type: "format",
      definition: countryCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "department",
      type: "format",
      definition: departmentCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "euvat",
      type: "format",
      definition: euVatCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "iban",
      type: "format",
      definition: ibanCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "insee",
      type: "format",
      definition: inseeCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "naf",
      type: "format",
      definition: nafCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "nic",
      type: "format",
      definition: nicCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "objectid",
      type: "format",
      definition: objectidCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "phone",
      type: "format",
      definition: phoneCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "phonetrunc",
      type: "format",
      definition: phonetruncCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "postcode",
      type: "format",
      definition: postcodeCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "rna",
      type: "format",
      definition: rnaCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "siren",
      type: "format",
      definition: sirenCustomFormat,
    });
    validator.registerCustomKeyword({
      name: "siret",
      type: "format",
      definition: siretCustomFormat,
    });

    // register keywords (compile)
    validator.registerCustomKeyword({
      type: "keyword",
      definition: coordinatesKeyword,
    });

    // register macros
    validator.registerCustomKeyword({
      type: "keyword",
      definition: macroKeyword,
    });
    validator.registerCustomKeyword({
      type: "keyword",
      definition: castKeyword,
    });
    validator.registerCustomKeyword({
      type: "keyword",
      definition: sanitizeKeyword,
    });

    this.keywords.forEach((keyword) => {
      validator.registerCustomKeyword(keyword);
    });

    this.validators.forEach(([name, schema]) => {
      validator.registerValidator(schema, name);
    });
  }
}
