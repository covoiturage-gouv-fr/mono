/* eslint-disable @typescript-eslint/restrict-template-expressions */

import { getApiUrl } from "@/helpers/api";
import { send } from "@/hooks/send";
import { toUserError } from "@/hooks/useApi";
import { useCallback, useState } from "react";
import { ZodError, type ZodType } from "zod";

export const formatErrors = (formattedErrors: Record<string, string[] | undefined>): Record<string, string> => {
  return Object.keys(formattedErrors).reduce(
    (acc, key) => {
      acc[key] = formattedErrors[key]?.[0] ?? "";
      return acc;
    },
    {} as Record<string, string>,
  );
};

// Levée avant tout appel réseau : le formulaire reste ouvert et affiche ses erreurs de champ.
export class FormValidationError extends Error {
  constructor(public readonly fields: Record<string, string>) {
    super("Formulaire invalide");
  }
}

export const useActionsModal = <T extends Record<string, unknown>>() => {
  const [openModal, setOpenModalState] = useState(false);
  const [typeModal, setTypeModal] = useState<"update" | "delete" | "create">("update");
  const [currentRow, setCurrentRow] = useState<T | Record<string, unknown>>({});
  const [errors, setErrors] = useState<Record<string, string> | undefined>({});
  const [submitData, setSubmitData] = useState<T>();
  const [submitError, setSubmitError] = useState<Error>();
  const [submitLoading, setSubmitLoading] = useState<boolean>(true);

  // Une nouvelle ouverture repart sans l'erreur de la précédente.
  const setOpenModal = (open: boolean) => {
    if (open) setSubmitError(undefined);
    setOpenModalState(open);
  };

  const modalTitle =(type: "update" | "delete" | "create") => {
    switch (type) {
      case "update":
        return "Modifier";
      case "delete":
        return "Supprimer";
      case "create":
        return "Ajouter";
      default:
        return "Action";
    }
  };
  // Applique plusieurs champs d'un coup (ex. opérateur + SIRET) et revalide la ligne.
  const validateInputsChange = <T extends Record<string, unknown>>(schema: ZodType<T>, patch: Partial<T>) => {
    setCurrentRow((prev) => {
      const updatedRow = { ...prev, ...patch };
      try {
        schema.parse(updatedRow);
        setErrors({});
      } catch (error) {
        if (error instanceof ZodError) {
          setErrors(formatErrors(error.flatten().fieldErrors));
        }
      }
      return updatedRow;
    });
  };
  const validateInputChange = <T extends Record<string, unknown>>(
    schema: ZodType<T>,
    field: keyof T,
    value: T[typeof field],
  ) => validateInputsChange(schema, { [field]: value } as Partial<T>);

  const submitModal = useCallback(
    async (url: string, validationSchema: ZodType) => {
      try {
        // Le corps envoyé est la version validée (rognée, normalisée) ; les clés hors schéma (id…) sont conservées.
        let payload: Record<string, unknown> = currentRow;
        if (typeModal !== "delete") {
          const result = validationSchema.safeParse(currentRow);
          if (!result.success) {
            const errors = formatErrors(result.error.flatten().fieldErrors);
            setErrors(errors);
            throw new FormValidationError(errors);
          }
          payload = { ...currentRow, ...(result.data as Record<string, unknown>) };
        } else {
          setErrors({});
        }
        setSubmitLoading(true);
        setSubmitError(undefined);
        const target = getApiUrl("v3", typeModal === "delete" ? `${url}/${currentRow.id}` : url);
        const method = { update: "PUT", delete: "DELETE", create: "POST" }[typeModal] as "PUT" | "DELETE" | "POST";
        const parsed = await send<unknown>(method, target, typeModal === "delete" ? undefined : payload);
        const res = (parsed ?? {}) as T & { message?: string; outcome?: string };
        setSubmitData(res);
        return res;
      } catch (e) {
        const error = toUserError(e);
        // Une erreur de champ s'affiche sous le champ, pas dans l'encart d'erreur de la modale.
        if (!(e instanceof FormValidationError)) setSubmitError(error);
        throw error;
      } finally {
        setSubmitLoading(false);
      }
    },
    [currentRow, typeModal],
  );

  return {
    modalTitle,
    currentRow,
    setCurrentRow,
    errors,
    setErrors,
    openModal,
    setOpenModal,
    typeModal,
    setTypeModal,
    validateInputChange,
    validateInputsChange,
    submitModal,
    submitLoading,
    submitError,
    submitData,
    setSubmitData,
    setSubmitError,
    setSubmitLoading,
  };
};
