import type { ErrorObject } from "ajv";
import type { ProviderInterface } from "../core/index.ts";
import type { NewableType } from "../shared/index.ts";

export interface ValidatorInterface extends ProviderInterface {
  errors: ErrorObject[];
  registerValidator(
    definition: unknown,
    target?: NewableType<unknown> | string,
  ): ValidatorInterface;
  registerCustomKeyword(definition: unknown): ValidatorInterface;
  validate(data: unknown, validator?: string): Promise<boolean>;
}

export abstract class ValidatorInterfaceResolver implements ValidatorInterface {
  errors: ErrorObject[] = [];
  boot(): void {
    return;
  }
  registerValidator(
    _definition: unknown,
    _target?: NewableType<unknown> | string,
  ): ValidatorInterface {
    throw new Error();
  }
  registerCustomKeyword(_definition: unknown): ValidatorInterface {
    throw new Error();
  }
  async validate(_data: unknown, _validator?: string): Promise<boolean> {
    throw new Error();
  }
}
