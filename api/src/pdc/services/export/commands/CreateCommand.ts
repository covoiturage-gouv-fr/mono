import { coerceDate } from "#/ilos/cli/index.ts";
import { command, type CommandInterface } from "#/ilos/common/index.ts";
import { taggedLogger } from "#/lib/logger/tagged.ts";
import type { Timezone } from "#/pdc/providers/validator/index.ts";
import { ExportTarget } from "../models/Export.ts";
import { ExportParams } from "../models/ExportParams.ts";
import { ExportRepositoryInterfaceResolver } from "../repositories/ExportRepository.ts";
import { TerritoryServiceInterfaceResolver } from "../services/TerritoryService.ts";

const log = taggedLogger("[export]", { maxLength: 512 });

export type Options = {
  created_by: number;
  operator_id: number[];
  territory_id: number[];
  target: ExportTarget;
  geo: string[];
  start: Date;
  end: Date;
  tz: Timezone;
};

export class CreateCommand implements CommandInterface {
  static readonly ilos = command({
    signature: "export:create",
    description: "Create an export request",
    options: [
      {
        signature: "-c, --created_by <created_by>",
        description: "User id",
        default: 0,
        coerce(value: string): number {
          return parseInt(value, 10);
        },
      },
      {
        signature: "-o, --operator_id [operator_id...]",
        description: "[repeatable] Operator id",
        default: [],
      },
      {
        signature: "--target <target>",
        description: "Select which fields to export (territory*, operator)",
        default: ExportTarget.TERRITORY,
        coerce(value: string): ExportTarget {
          if (Object.values(ExportTarget).includes(value as ExportTarget)) {
            return value as ExportTarget;
          }

          log.warn("invalid target, using default", { target: value, default: ExportTarget.TERRITORY });
          return ExportTarget.TERRITORY;
        },
      },
      {
        signature: "-t, --territory [territory_id...]",
        description: "[repeatable] Territory id",
        default: [],
      },
      {
        signature: "-g --geo <geo...>",
        description: "[repeatable] Geo selector <type>:<code> (types: aom, com, epci, dep, reg)",
        default: [],
      },
      {
        signature: "-s, --start <start>",
        description: "Start date (YYYY-MM-DD)",
        default: null,
        coerce: coerceDate,
      },
      {
        signature: "-e, --end <end>",
        description: "End date (YYYY-MM-DD)",
        default: null,
        coerce: coerceDate,
      },
      {
        signature: "--tz <tz>",
        description: "Output timezone",
        default: "Europe/Paris",
      },
    ],
  });
  static readonly inject = [ExportRepositoryInterfaceResolver, TerritoryServiceInterfaceResolver] as const;

  protected exportRepository: ExportRepositoryInterfaceResolver;
  protected territoryService: TerritoryServiceInterfaceResolver;
  constructor(
    exportRepository: ExportRepositoryInterfaceResolver,
    territoryService: TerritoryServiceInterfaceResolver,
  ) {
    this.exportRepository = exportRepository;
    this.territoryService = territoryService;
  }

  public async call(options: Options): Promise<void> {
    const {
      created_by,
      operator_id,
      geo,
      start: start_at,
      end: end_at,
      tz,
      target: optionTarget,
    } = options;

    const geo_selector = this.territoryService.geoStringToObject(geo) ?? undefined;

    const { uuid, target, status, params } = await this.exportRepository.create(
      {
        created_by,
        target: optionTarget,
        params: new ExportParams({
          start_at,
          end_at,
          operator_id: operator_id.map((s) => parseInt(s as unknown as string, 10)),
          // TODO add support for the territory_id (territory_group._id)
          // TODO add support for the SIREN to select the territory
          geo_selector: await this.territoryService.resolve({ geo_selector, start_at, end_at }),
          display_selector: this.territoryService.displaySelector({ geo_selector, start_at, end_at }),
          tz,
          target: optionTarget,
        }),
      },
    );

    log.info("request created", {
      uuid,
      target,
      status,
      start_at: new Date(params.get().start_at).toISOString(),
      end_at: new Date(params.get().end_at).toISOString(),
    });
  }
}
