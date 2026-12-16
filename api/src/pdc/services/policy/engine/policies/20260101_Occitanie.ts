import { formatInTimeZone } from "dep:date-fns-tz";
import { set } from "@/lib/object/index.ts";
import type { RunnableSlices } from "../../interfaces/engine/PolicyInterface.ts";
import {
  OperatorsEnum,
  type PolicyHandlerInterface,
  type PolicyHandlerParamsInterface,
  type StatelessContextInterface,
  TerritoryCodeEnum,
} from "../../interfaces/index.ts";
import { NotEligibleTargetException } from "../exceptions/NotEligibleTargetException.ts";
import { dateRange } from "../helpers/dateRange.ts";
import { getOperatorsAt, type TimestampedOperators } from "../helpers/getOperatorsAt.ts";
import { getLocalAomsAt } from "../helpers/getLocalAomsAt.ts";
import { isOperatorClassOrThrow } from "../helpers/isOperatorClassOrThrow.ts";
import { isOperatorOrThrow } from "../helpers/isOperatorOrThrow.ts";
import { LimitTargetEnum, watchForGlobalMaxAmount, watchForPersonMaxTripByDay } from "../helpers/limits.ts";
import { onDistanceRange, onDistanceRangeOrThrow } from "../helpers/onDistanceRange.ts";
import { perKm, perSeat } from "../helpers/per.ts";
import { startsAndEndsAt, startsOrEndsAt } from "../helpers/position.ts";
import { startsAndEndsAtOrThrow } from "../helpers/startsAndEndsAtOrThrow.ts";
import { occitanie2026Data } from "./20260101_Occitanie.data.ts";
import { AbstractPolicyHandler } from "./AbstractPolicyHandler.ts";

function getContribution(ctx: StatelessContextInterface): number {
  return ctx.carpool.passenger_contribution || 0;
}

// Périodes booster : ajouter une plage dateRange(début, fin) par nouvelle période (bornes incluses)
const BOOSTER_DATES = [
  ...dateRange("2026-10-01", "2026-10-31"),
];

// pas atDate : il dépend du fuseau de l'hôte
function isBooster(ctx: StatelessContextInterface): boolean {
  return BOOSTER_DATES.includes(formatInTimeZone(ctx.carpool.datetime, "Europe/Paris", "yyyy-MM-dd"));
}

// Booster : un financement déclaré ni par l'opérateur, ni par une AOM, ni par un délégataire est un financement employeur
function hasEmployerFunding(ctx: StatelessContextInterface): boolean {
  const operatorSiren = ctx.carpool.operator_siret?.slice(0, 9);
  return (ctx.carpool.operator_incentives ?? []).some(({ siret }) => {
    const siren = siret.slice(0, 9);
    return siren !== operatorSiren && !occitanie2026Data.notEmployerSirens.has(siren);
  });
}

function startsOrEndsWithinArea(ctx: StatelessContextInterface) {
  const { areas } = occitanie2026Data;
  return startsOrEndsAt(ctx, { [TerritoryCodeEnum.Arr]: areas });
}

function filterInnerAOMOrThrow(ctx: StatelessContextInterface): void {
  const { inner, innerEnds } = occitanie2026Data;

  // une AOM locale dont la campagne est finie à la date du trajet est traitée comme l'AOM Région
  const excluded = getLocalAomsAt(inner, innerEnds, ctx.carpool.datetime);
  const isInner = startsAndEndsAt(ctx, { [TerritoryCodeEnum.Mobility]: excluded });
  if (!isInner) return;

  // throw if start and end are within the same AOM
  if (ctx.carpool.start[TerritoryCodeEnum.Mobility] === ctx.carpool.end[TerritoryCodeEnum.Mobility]) {
    throw new NotEligibleTargetException("Trips within the same inner AOM are rejected");
  }
}

// Éligibilité
//
//   ● Opérateurs : BlaBlaCar Daily, Karos, Mobicoop
//   ● Classe de preuve : B ou C
//   ● Contribution passager : minimum 0,50 € par trajet (exception booster : voir plus bas)
//   ● Distance : 2 à 30 km inclus, 2 à 50 km inclus si l'origine et/ou la destination est dans un
//     bassin de mobilité (Annexe 1 : Mende, Armagnac, Rodez, Alès)
//   ● Hors bassin : départ ET arrivée dans la région Occitanie, et dans l'AOM Région ou une AOM locale
//     (Annexe 2) ; une extrémité en bassin dispense de ce contrôle de région
//   ● Exclusion des trajets internes à une AOM locale (Annexe 2), ex. Narbonne -> Narbonne, y compris
//     en bassin ; les trajets entre deux AOM différentes restent éligibles
//   ● Une AOM locale dont la campagne est terminée (innerEnds, heure de Paris) est réintégrée :
//     ses trajets internes ne sont plus exclus à partir de cette date
//   ● 2 trajets / jour / passager ;
//   ● 6 trajets / jour / conducteur ;
//
// Booster (dates dans BOOSTER_DATES, 1re période : octobre 2026) :
//   ● Distance : 2 à 50 km inclus sur toutes les zones
//   ● Contribution passager : 0,50 € à 2,00 €, sans minimum si un financement employeur est déclaré
//   ● Incitation fixe par passager, sans déduction de la contribution ni plafond à 2 €
//

// Politique de la région Occitanie
export const Occitanie20262027 = class extends AbstractPolicyHandler implements PolicyHandlerInterface {
  static readonly id = "occitanie_2026";

  public max_amount: number;
  protected operators: TimestampedOperators = [
    {
      date: new Date("2026-01-01T00:00:00+0100"),
      operators: [
        OperatorsEnum.BLABLACAR_DAILY,
        OperatorsEnum.KAROS,
        OperatorsEnum.MOBICOOP,
      ],
    },
  ];

  protected operator_class = ["B", "C"];

  // Tranches de calcul des incitations :
  protected slices: RunnableSlices = [
    // De 2 à 20km : 2€ par passager transporté - contribution passager
    // Application du seuil au global
    {
      start: 2_000,
      end: 20_000,
      fn: (ctx: StatelessContextInterface) => perSeat(ctx, 200) - getContribution(ctx),
    },

    // De 20 à 30km : 0,10 € par trajet par km par passager moins la contribution du passager, plafonné à 2,00 €
    // Application du seuil au global
    {
      start: 20_000,
      end: 30_000,
      fn: (ctx: StatelessContextInterface) => perSeat(ctx, perKm(ctx, { amount: 10 })) - getContribution(ctx),
    },

    // Pour les trajets au-delà de 30km et jusqu’à 50km sur les bassins listés en annexe 1 : plafonné à 2€ par passager transporté
    // Application du seuil au global
    {
      start: 30_000,
      end: 50_000,
      fn: (ctx: StatelessContextInterface) => {
        // Slice is not available on non-specific area
        if (!ctx.data?.area) return 0;

        // On specific areas, the calculation is the same as the second slice
        return perSeat(ctx, perKm(ctx, { amount: 10 })) - getContribution(ctx);
      },
    },
  ];

  protected boosterSlices: RunnableSlices = [
    { start: 2_000, end: 7_000, fn: (ctx: StatelessContextInterface) => perSeat(ctx, 250) },
    // max exclusif : 50 km inclus
    { start: 7_000, end: 50_001, fn: (ctx: StatelessContextInterface) => perSeat(ctx, 350) },
  ];

  constructor(max_amount: number) {
    super();
    this.max_amount = max_amount;
    this.limits = [
      [
        "9f66ccb6-6464-4a7f-a5dc-8e90fe7b1a8b",
        6,
        watchForPersonMaxTripByDay,
        LimitTargetEnum.Driver,
      ],
      [
        "3e8aeda5-793a-4bd7-b11f-66bd14dc0b08",
        2,
        watchForPersonMaxTripByDay,
        LimitTargetEnum.Passenger,
      ],
      [
        "db8ac0ab-a2e8-4104-b2a9-6c4afd60e020",
        max_amount,
        watchForGlobalMaxAmount,
      ],
    ];
  }

  protected processExclusions(ctx: StatelessContextInterface) {
    const booster = isBooster(ctx);

    // Exclusion des trajets dont la contribution passager est nulle
    // Le ticket passager minimum est de 0,5 € par trajet, sauf financement employeur en booster.
    if (getContribution(ctx) < 50 && !(booster && hasEmployerFunding(ctx))) {
      throw new NotEligibleTargetException("Passenger contribution is too low");
    }

    if (booster && getContribution(ctx) > 200) {
      throw new NotEligibleTargetException("Passenger contribution is too high");
    }

    // Opérateurs : BlaBlaCar Daily, Karos, Mobicoop
    isOperatorOrThrow(ctx, getOperatorsAt(this.operators, ctx.carpool.datetime));

    // Classe de preuve : B ou C
    isOperatorClassOrThrow(ctx, this.operator_class);

    // Départ ou Arrivée dans un bassin
    // Distance : au minimum 2.000 et au maximum 30.000 inclus sauf sur les bassins de mobilité
    // de Mende, d’Armagnac, de Rodez, d’Alès (cf. Annexe 1) et dans ce cas les trajets éligibles
    // sont au minimum 2.000 et au maximum 50.000 inclus dont l’origine et/ou la destination est dans le bassin.
    set(ctx, "data.area", startsOrEndsWithinArea(ctx)); // boolean
    if (ctx.data!.area) {
      onDistanceRangeOrThrow(ctx, { min: 2_000, max: booster ? 50_001 : 50_000 });
      // Pas de trajet interne à une AOM locale, y compris dans un bassin
      filterInnerAOMOrThrow(ctx);
    } else {
      onDistanceRangeOrThrow(ctx, { min: 2_000, max: booster ? 50_001 : 30_000 });
      // Départ ET arrivée dans la région Occitanie (limite max)
      startsAndEndsAtOrThrow(ctx, { [TerritoryCodeEnum.Region]: [occitanie2026Data.region[TerritoryCodeEnum.Region]] });

      // Départ ET arrivée dans le périmètre de l'AOM Région et des AOM locales...
      startsAndEndsAtOrThrow(ctx, {
        [TerritoryCodeEnum.Mobility]: [
          ...occitanie2026Data.inner,
          occitanie2026Data.region[TerritoryCodeEnum.Mobility],
        ],
      });

      // ...hors trajets internes aux autres Autorités Organisatrices de Mobilité de la Région (cf. Annexe 2) ;
      // sauf si les AOM sont différentes
      filterInnerAOMOrThrow(ctx);
    }
  }

  override processStateless(ctx: StatelessContextInterface): void {
    this.processExclusions(ctx);
    super.processStateless(ctx);

    const booster = isBooster(ctx);

    // Calcul de l'incitation pour la tranche cible
    let amount = 0;
    for (const { start, end, fn } of booster ? this.boosterSlices : this.slices) {
      if (onDistanceRange(ctx, { min: start, max: end })) {
        amount = fn(ctx);
      }
    }

    // Application du seuil d'incitation maximal de 2,00 €
    // et minimal de 0,00 €
    ctx.incentive.set(Math.max(booster ? amount : Math.min(200, amount), 0));
  }

  params(): PolicyHandlerParamsInterface {
    return {
      tz: "Europe/Paris",
      slices: this.slices,
      operators: getOperatorsAt(this.operators),
      limits: { glob: this.max_amount },
      booster_dates: [...BOOSTER_DATES],
    };
  }
};
