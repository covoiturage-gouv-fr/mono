import {
  array,
  assign,
  boolean,
  enums,
  Infer,
  integer,
  nullable,
  object,
  optional,
  pattern,
  refine,
  size,
  string,
} from "@/lib/superstruct/index.ts";
import { Id, PlainText, Serial, Uuid } from "@/pdc/providers/superstruct/shared/index.ts";

const TerritoryType = enums(["com", "epci", "aom", "dep", "reg", "country", "custom"]);
const Eligibilite = enums(["tous", "jeunes_18_25", "demandeurs_emploi", "mineurs", "autre"]);
// Chaîne AAAA-MM-JJ (comparable telle quelle) ; `DateOnly` partagé convertit en Date.
// Aller-retour : refuse les dates impossibles (2026-02-31) que Postgres rejetterait en 500.
const IsoDate = refine(pattern(string(), /^\d{4}-\d{2}-\d{2}$/), "iso_date", (v) => {
  const d = new Date(`${v}T00:00:00Z`);
  return (!Number.isNaN(d.getTime()) && d.toISOString().slice(0, 10) === v) || "Date invalide";
});
// Centimes ou nombres de trajets / km : entiers positifs, bornés au int Postgres.
const Count = nullable(size(integer(), 0, 2147483647));
const LongText = refine(size(string(), 0, 2000), "plaintext", (v) => !/[<>]/.test(v) || "Balises interdites");

const fields = {
  territory_type: TerritoryType,
  territory_code: pattern(string(), /^[0-9A-Za-z]{1,20}$/),
  territory_label: PlainText,
  operator_ids: size(array(Serial), 1, 50),
  premiere_campagne: boolean(),
  date_debut: IsoDate,
  date_fin: nullable(IsoDate),
  budget_incitations: Count,
  conducteur_montant_min_par_passager: Count,
  conducteur_montant_max_par_passager: Count,
  conducteur_montant_max_par_mois: Count,
  conducteur_trajets_max_par_mois: Count,
  passager_gratuite: boolean(),
  passager_eligible_gratuite: nullable(Eligibilite),
  passager_reduction_ticket: boolean(),
  passager_eligibilite_reduction: nullable(Eligibilite),
  passager_montant_ticket: Count,
  passager_trajets_max_par_mois: Count,
  zone_sens_des_trajets: nullable(enums(["ET", "OU", "ET/OU"])),
  zone_exclusion: boolean(),
  zone_exclusion_liste: nullable(LongText),
  autre_exclusion: nullable(LongText),
  trajet_distance_min: Count,
  trajet_distance_max: Count,
  trajet_classe_preuve: size(array(enums(["A", "B", "C"])), 1, 3),
  lien_page_collectivite: nullable(pattern(size(string(), 0, 500), /^https?:\/\/[^\s<>"]+$/)),
  autres_informations: nullable(LongText),
};

type Fields = Infer<ReturnType<typeof object<typeof fields>>>;

// Mêmes règles croisées que le formulaire app-partners (helpers/externalCampaign.ts).
export function crossRuleError(c: Fields): string | true {
  if (c.date_fin && c.date_fin < c.date_debut) return "date_fin doit suivre date_debut";
  const minP = c.conducteur_montant_min_par_passager;
  const maxP = c.conducteur_montant_max_par_passager;
  if (minP !== null && maxP !== null && minP > maxP) return "montant min par passager supérieur au max";
  if (
    c.trajet_distance_min !== null && c.trajet_distance_max !== null && c.trajet_distance_min > c.trajet_distance_max
  ) {
    return "distance min supérieure à la max";
  }
  if (c.passager_gratuite && !c.passager_eligible_gratuite) return "éligibilité à la gratuité requise";
  if (c.passager_reduction_ticket && !c.passager_eligibilite_reduction) return "éligibilité à la réduction requise";
  if (c.zone_exclusion && !c.zone_exclusion_liste?.trim()) return "liste des zones exclues requise";
  return true;
}

// territory_id : territoire simulé par l'équipe RPC, ignoré pour les autres appelants.
export const CreateExternalCampaign = refine(
  assign(object(fields), object({ territory_id: optional(Id) })),
  "external_campaign",
  crossRuleError,
);
export const UpdateExternalCampaign = refine(
  assign(object(fields), object({ uuid: Uuid })),
  "external_campaign",
  crossRuleError,
);
// Identifiant public : l'_id interne n'est jamais exposé.
export const ExternalCampaignId = object({ uuid: Uuid });
// operator_id / territory_id : simulation de l'équipe RPC, ignorés pour les autres appelants.
export const ExternalCampaigns = object({
  uuid: optional(Uuid),
  operator_id: optional(Id),
  territory_id: optional(Id),
});

export type CreateExternalCampaign = Infer<typeof CreateExternalCampaign>;
export type UpdateExternalCampaign = Infer<typeof UpdateExternalCampaign>;
export type ExternalCampaignId = Infer<typeof ExternalCampaignId>;
export type ExternalCampaigns = Infer<typeof ExternalCampaigns>;
