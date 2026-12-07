import { apiErrorMessage } from "@/hooks/useApi";

export const descriptiveSheetUrlError = (status: number, body: unknown): string => {
  switch (status) {
    case 400:
      return "Adresse invalide : saisissez une URL commençant par https://";
    case 403:
      return "Vous n'avez pas les droits pour modifier cette campagne.";
    default:
      return apiErrorMessage(status, body);
  }
};
