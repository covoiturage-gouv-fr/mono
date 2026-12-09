import AdminTable from "@/components/common/AdminTable";
import AlertMessage from "@/components/common/AlertMessage";
import LoadError from "@/components/common/LoadError";
import { Modal } from "@/components/common/Modal";
import Pagination from "@/components/common/Pagination";
import { getApiUrl } from "@/helpers/api";
import { formatErrors, FormValidationError, useActionsModal } from "@/hooks/useActionsModal";
import { send } from "@/hooks/send";
import { errorKind, toUserError, useApi } from "@/hooks/useApi";
import { useUrlSearch } from "@/hooks/useUrlSearch";
import { type AuthContextProps } from "@/interfaces/auth";
import type { Company, TerritoriesInterface, TerritorySelectorsInterface } from "@/interfaces/dataInterface";
import { useAuth } from "@/providers/AuthProvider";
import { fr } from "@codegouvfr/react-dsfr";
import Button from "@codegouvfr/react-dsfr/Button";
import ButtonsGroup from "@codegouvfr/react-dsfr/ButtonsGroup";
import Input from "@codegouvfr/react-dsfr/Input";
import { useEffect, useMemo, useState } from "react";
import { z } from "zod";

export default function TerritoriesTable(props: { title: string; id: number | null }) {
  const { user }: AuthContextProps = useAuth();
  const [currentPage, setCurrentPage] = useState(1);
  const { search, debouncedSearch, onChangeSearch: setSearchValue } = useUrlSearch();
  const [selector, setSelector] = useState<TerritorySelectorsInterface>();
  const modal = useActionsModal<TerritoriesInterface["data"][0]>();
  const [alert, setAlert] = useState<"create" | "update" | "delete" | "error">();
  const [submitError, setSubmitError] = useState<Error>();
  const onChangePage = (page: number) => {
    setCurrentPage(page);
  };
  const onChangeSearch = (search: string) => {
    setSearchValue(search);
    setCurrentPage(1);
  };
  const url = useMemo(() => {
    const urlObj = new URL(getApiUrl("v3", "dashboard/territories?limit=25"));
    if (props.id) {
      urlObj.searchParams.set("id", props.id.toString());
    }
    if (currentPage !== 1) {
      urlObj.searchParams.set("offset", ((currentPage - 1) * 25).toString());
    }
    if (debouncedSearch !== "") {
      urlObj.searchParams.set("search", debouncedSearch);
    }
    return urlObj.toString();
  }, [props.id, currentPage, debouncedSearch]);
  const { data, error: territoriesError, refetch: refetchTerritories } = useApi<TerritoriesInterface>(url);
  const totalPages = () => {
    if (data) {
      return Math.ceil(data.meta.pagination.total / data.meta.pagination.limit);
    }
    return 1;
  };
  const totalRecords = data?.meta.pagination.total ?? 0;
  const headers = ["Identifiant", "Nom", "Siret", "Actions"];
  const dataTable =
    data?.data.map((d) => [
      d._id,
      d.name,
      d.siret,
      <ButtonsGroup
        key={d._id}
        buttons={[
          {
            children: "supprimer",
            iconId: "fr-icon-delete-bin-line",
            onClick: () => {
              modal.setCurrentRow(d);
              modal.setOpenModal(true);
              modal.setTypeModal("delete");
            },
          },
        ]}
        buttonsSize="small"
        inlineLayoutWhen="lg and up"
      />,
    ]) ?? [];

  const formSchema = z.object({
    name: z
      .string()
      .trim()
      .min(3, { message: "Le nom doit contenir au moins 3 caractères" })
      .max(256, { message: "Le nom ne peut pas dépasser 256 caractères" })
      .regex(/^[^<>]*$/, { message: "Les caractères < et > ne sont pas autorisés" }),
    siret: z.string().regex(/^\d{14}$/, { message: "Le SIRET doit contenir 14 chiffres" }),
  });
  const fetchCompany = (siret: string) =>
    send<Company>("POST", getApiUrl("v3", "company/fetch"), { siret }).catch((e: unknown) => {
      const kind = errorKind(e);
      if (kind === "server" || kind === "unavailable") {
        throw new Error("La recherche d'entreprise est indisponible pour le moment. Réessayez plus tard.");
      }
      throw kind === "validation" || kind === "notFound" ? new Error("Aucune entreprise trouvée pour ce SIRET.") : e;
    });

  const findGeoBySiren = async (siret: string): Promise<Response> => {
    return await fetch(getApiUrl("v3", "territory/findGeoBySiren"), {
      credentials: "include",
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        siren: siret.substring(0, 9),
      }),
    });
  };

  const submitModal = async (url: string) => {
    if (modal.typeModal === "create") {
      const result = formSchema.safeParse(modal.currentRow);
      if (!result.success) {
        const errors = formatErrors(result.error.flatten().fieldErrors);
        modal.setErrors(errors);
        throw new FormValidationError(errors);
      }
    }
    if (modal.typeModal === "delete") {
      await send("DELETE", getApiUrl("v3", `${url}/${modal.currentRow?._id as string}`));
    } else if (modal.typeModal === "create") {
      const company = await fetchCompany(modal.currentRow.siret as string);
      await send("POST", getApiUrl("v3", url), { ...modal.currentRow, company_id: company._id, selector });
    }
  };

  // Recherche géo à la saisie du SIRET, en création seulement : en suppression, elle écrasait
  // le nom affiché dans la confirmation par celui de l'AOM trouvée.
  useEffect(() => {
    const siretValidated = async () => {
      if (modal.typeModal === "create" && !modal.errors?.siret && modal.currentRow.siret) {
        const geoResponse = await findGeoBySiren(modal.currentRow.siret as string);
        if (geoResponse.ok) {
          const body = (await geoResponse.json()) as { aom_siren: string; aom_name: string };
          if (body.aom_siren && body.aom_name) {
            modal.setCurrentRow({
              ...modal.currentRow,
              name: body.aom_name,
            });
            modal.validateInputChange(formSchema, "name", body.aom_name);
            setSelector({
              aom: [body.aom_siren],
            });
          }
        }
      }
    };
    void siretValidated();
    // eslint-disable-next-line react-hooks/exhaustive-deps -- modal change à chaque rendu : recherche géo seulement quand le SIRET change
  }, [modal.errors?.siret, modal.currentRow.siret]);

  return (
    <>
      {alert === "delete" && (
        <AlertMessage
          title="Suppression réussie"
          message="Le territoire a été supprimé."
          typeAlert={alert}
          onClose={() => setAlert(undefined)}
        />
      )}
      {alert === "create" && (
        <AlertMessage
          title="Territoire ajouté avec succès"
          message="Le territoire a été enregistré dans la base de données."
          typeAlert={alert}
          onClose={() => setAlert(undefined)}
        />
      )}
      {alert === "update" && (
        <AlertMessage
          title="Territoire modifié avec succès"
          message="Le territoire a été enregistré dans la base de données."
          typeAlert={alert}
          onClose={() => setAlert(undefined)}
        />
      )}
      <h3 className={fr.cx("fr-callout__title")}>{props.title}</h3>
      {user?.role === "registry.admin" && (
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-end", marginBottom: "1rem" }}>
          <Button
            iconId="fr-icon-add-circle-line"
            onClick={() => {
              modal.setCurrentRow({ name: "", siret: "" });
              modal.setOpenModal(true);
              modal.setErrors({});
              modal.setTypeModal("create");
            }}
            title="Ajouter un territoire"
            size="small"
          >
            Ajouter
          </Button>
          <Input
            label="Rechercher"
            state={search !== "" ? (totalRecords <= 0 ? "error" : "success") : "default"}
            stateRelatedMessage={totalRecords + " résultats"}
            hintText="Nom / SIRET"
            nativeInputProps={{
              type: "text",
              value: search ?? "",
              onChange: (e) => onChangeSearch(e.target.value),
            }}
          />
        </div>
      )}
      {territoriesError && <LoadError error={territoriesError} onRetry={() => void refetchTerritories()} />}
      <AdminTable data={dataTable} headers={headers} />
      <Pagination count={totalPages()} defaultPage={currentPage} onChange={onChangePage} />
      <Modal
        open={modal.openModal}
        title={modal.modalTitle(modal.typeModal)}
        error={submitError?.message}
        onOpen={() => Promise.resolve(setSubmitError(undefined))}
        onClose={() => modal.setOpenModal(false)}
        onSubmit={async () => {
          try {
            setSubmitError(undefined);
            await submitModal("dashboard/territory");
            setAlert(modal.typeModal);
          } catch (e) {
            // Champ invalide ou erreur API : la modale reste ouverte avec la saisie et l'erreur.
            if (!(e instanceof FormValidationError)) setSubmitError(toUserError(e));
            return false;
          }
          await refetchTerritories();
        }}
      >
        <>
          {(modal.typeModal === "update" || modal.typeModal === "create") && (
            <>
              <Input
                label="Siret"
                state={modal.errors?.siret ? "error" : "default"}
                stateRelatedMessage={modal.errors?.siret ?? ""}
                nativeInputProps={{
                  "aria-invalid": !!modal.errors?.siret,
                  type: "text",
                  value: (modal.currentRow.siret as string) ?? "",
                  onChange: (e) => {
                    modal.validateInputChange(formSchema, "siret", e.target.value);
                  },
                }}
              />
              <Input
                label="Nom du territoire"
                state={modal.errors?.name ? "error" : "default"}
                stateRelatedMessage={modal.errors?.name ?? ""}
                nativeInputProps={{
                  "aria-invalid": !!modal.errors?.name,
                  type: "text",
                  value: (modal.currentRow.name as string) ?? "",
                  onChange: (e) => {
                    modal.validateInputChange(formSchema, "name", e.target.value);
                  },
                }}
              />
            </>
          )}
          {modal.typeModal === "delete" &&
            `Êtes-vous sûr de vouloir supprimer le territoire ${(modal.currentRow?.name as string) ?? ""} ?`}
        </>
      </Modal>
    </>
  );
}
