import { parseViolations, violationLines } from "@/helpers/apiViolations";
import { apiErrorMessage } from "@/hooks/useApi";

// Libellés du formulaire (ExternalCampaignForm.tsx) par champ de l'API.
const FIELD_LABELS: Record<string, string> = {
  territory_type: "Territoire",
  territory_code: "Territoire",
  operator_ids: "Opérateurs participants",
  premiere_campagne: "Première campagne sur ce territoire",
  date_debut: "Date de début",
  date_fin: "Date de fin",
  budget_incitations: "Budget des incitations",
  conducteur_montant_min_par_passager: "Montant minimum par passager",
  conducteur_montant_max_par_passager: "Montant maximum par passager",
  conducteur_montant_max_par_mois: "Plafond mensuel",
  conducteur_trajets_max_par_mois: "Trajets maximum par mois (conducteur)",
  passager_gratuite: "Trajet gratuit pour le passager",
  passager_eligible_gratuite: "Qui bénéficie de la gratuité ?",
  passager_reduction_ticket: "Réduction sur le prix du trajet",
  passager_eligibilite_reduction: "Qui bénéficie de la réduction ?",
  passager_montant_ticket: "Prix payé par le passager",
  passager_trajets_max_par_mois: "Trajets maximum par mois (passager)",
  zone_sens_des_trajets: "Sens des trajets",
  zone_exclusion: "Des zones sont exclues",
  zone_exclusion_liste: "Zones exclues",
  autre_exclusion: "Autres exclusions",
  trajet_distance_min: "Distance minimale",
  trajet_distance_max: "Distance maximale",
  trajet_classe_preuve: "Classes de preuve acceptées",
  lien_page_collectivite: "Lien vers la page de la collectivité",
  autres_informations: "Autres informations",
};

const MAX_LINE_LENGTH = 300;

// Une ligne par problème, séparées par « \n » ; le repli reste apiErrorMessage.
export const campaignErrorMessage = (status: number, body: unknown): string => {
  // Les refus métier des campagnes (400 hors schéma, 403, 404, 409) sont des chaînes en français, contrairement aux autres pages.
  if ([400, 403, 404, 409].includes(status) && typeof body === "string" && body.trim()) {
    return body.slice(0, MAX_LINE_LENGTH);
  }
  const violations = status === 400 ? parseViolations(body) : undefined;
  // Les règles croisées arrivent rattachées à leur champ : « Date de fin : la date de fin doit suivre… ».
  return violations ? violationLines(violations, FIELD_LABELS).join("\n") : apiErrorMessage(status, body);
};
