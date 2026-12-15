import AlertMessage from "@/components/common/AlertMessage";
import LoadError from "@/components/common/LoadError";
import { Modal } from "@/components/common/Modal";
import { getApiUrl } from "@/helpers/api";
import { creatorName, formatAge, formatLastUsed } from "@/helpers/credentialsTable";
import { useActionsModal } from "@/hooks/useActionsModal";
import { send } from "@/hooks/send";
import { toUserError, useApi } from "@/hooks/useApi";
import {
  type CreateTokenResponseInterface as Credentials,
  type OperatorTokenInterface,
} from "@/interfaces/dataInterface";
import { fr } from "@codegouvfr/react-dsfr";
import Alert from "@codegouvfr/react-dsfr/Alert";
import Button from "@codegouvfr/react-dsfr/Button";
import ButtonsGroup from "@codegouvfr/react-dsfr/ButtonsGroup";
import Input from "@codegouvfr/react-dsfr/Input";
import Table from "@codegouvfr/react-dsfr/Table";
import Link from "next/link";
import { useMemo, useState } from "react";

export default function OperatorCredentialsTable(props: { title: string; operatorId: number }) {
  const [credentials, setCredentials] = useState<Credentials>();
  const [error, setError] = useState<Error>();
  const [secretVisible, setSecretVisible] = useState(false);
  const [copied, setCopied] = useState(false);
  const [label, setLabel] = useState("");
  const [createdLabel, setCreatedLabel] = useState("");

  const url = useMemo(() => {
    const urlObj = new URL(getApiUrl("v3", "auth/credentials"));
    urlObj.searchParams.set("operator_id", props.operatorId.toString());
    return urlObj.toString();
  }, [props.operatorId]);

  const { data, error: listError, refetch } = useApi<OperatorTokenInterface[]>(url);
  const modal = useActionsModal<OperatorTokenInterface>();
  const headers = ["Titre", "Identifiant clé", "Créée par", "Âge", "Dernière utilisation", "Actions"];
  const now = new Date();
  const dataTable =
    data?.map((d) => [
      d.label ?? "—",
      d.token_id,
      creatorName(d.created_by),
      <span key={`age-${d.token_id}`} title={d.created_at ? new Date(d.created_at).toLocaleString("fr-FR") : undefined}>
        {formatAge(d.created_at, now)}
      </span>,
      formatLastUsed(d.last_used_at, now),
      <ButtonsGroup
        key={d.token_id}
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

  const handleCreateCredentials = async () => {
    const trimmed = label.trim();
    const body = props.operatorId ? { operator_id: props.operatorId, ...(trimmed && { label: trimmed }) } : undefined;
    const created = await send<Credentials>("POST", getApiUrl("v3", "auth/credentials"), body);
    setCreatedLabel(trimmed);
    setSecretVisible(false);
    setCopied(false);
    setCredentials(created);
  };

  const copySecret = async () => {
    if (!credentials) return;
    try {
      await navigator.clipboard.writeText(credentials.secret_key);
      setCopied(true);
    } catch {
      setError(new Error("Copie impossible : affichez la clé et copiez-la manuellement."));
    }
  };

  const handleDeleteCredentials = async (tokenId: string) => {
    const url = new URL(getApiUrl("v3", "auth/credentials"));
    url.searchParams.set("token_id", tokenId);
    if (props.operatorId) url.searchParams.set("operator_id", props.operatorId.toString());
    await send("DELETE", url.toString());
  };

  return (
    <>
      {error && (
        <AlertMessage
          title="Une erreur s'est produite"
          message={error.message}
          typeAlert="error"
          onClose={() => setError(undefined)}
        />
      )}
      <h3 className={fr.cx("fr-callout__title")}>{props.title}</h3>
      {listError && <LoadError error={listError} onRetry={() => void refetch()} />}
      <div className={fr.cx("fr-text--md")}>
        <Link
          href="https://tech.covoiturage.beta.gouv.fr/#topic-connexion-a-l-api"
          target="_blank"
          aria-label={`Ouvrir une nouvelle fenêtre vers la documentation technique`}
        >
          Consulter la documentation technique
        </Link>
      </div>
      <>
        <Button
          iconId="fr-icon-add-circle-line"
          onClick={() => {
            setCredentials(undefined);
            setLabel("");
            modal.setOpenModal(true);
            modal.setErrors({});
            modal.setTypeModal("create");
          }}
          title="Générer une nouvelle clé d'API"
          size="small"
        >
          Générer
        </Button>
      </>
      {/* La clé n'est créée qu'à la validation (chaque ouverture de modale en créait une) et reste
          affichée sur la page tant qu'on ne la masque pas : elle n'est montrée qu'une seule fois. */}
      {credentials && (
        <Alert
          severity="success"
          title="Nouvelle clé d'API"
          className={fr.cx("fr-my-2w")}
          closable
          onClose={() => setCredentials(undefined)}
          description={
            <>
              {createdLabel && (
                <p>
                  Titre&nbsp;: <strong>{createdLabel}</strong>
                </p>
              )}
              <p>access_key</p>
              <code className="codeblock">{credentials.access_key}</code>
              <p className={fr.cx("fr-mt-2w")}>secret_key</p>
              {/* Masquée par défaut : l'écran peut être partagé ou capturé. */}
              <code className="codeblock" aria-label={secretVisible ? undefined : "secret_key masquée"}>
                {secretVisible ? credentials.secret_key : "•".repeat(16)}
              </code>
              <ButtonsGroup
                className={fr.cx("fr-mt-1w")}
                buttonsSize="small"
                inlineLayoutWhen="always"
                buttons={[
                  {
                    children: secretVisible ? "Masquer" : "Afficher",
                    iconId: "fr-icon-eye-line",
                    priority: "secondary",
                    nativeButtonProps: { "aria-pressed": secretVisible },
                    onClick: () => setSecretVisible((v) => !v),
                  },
                  {
                    children: copied ? "Copiée" : "Copier",
                    iconId: "fr-icon-clipboard-line",
                    priority: "tertiary",
                    onClick: () => void copySecret(),
                  },
                ]}
              />
              <p className={fr.cx("fr-mt-2w", "fr-text--bold")}>
                Attention, la clé n&apos;est affichée qu&apos;une seule fois.
              </p>
            </>
          }
        />
      )}
      <Table data={dataTable} headers={headers} colorVariant="blue-ecume" />
      <Modal
        open={modal.openModal}
        title={modal.typeModal === "create" ? "Générer une clé d'API" : "Supprimer une clé d'API"}
        onClose={() => modal.setOpenModal(false)}
        onSubmit={async () => {
          try {
            setError(undefined);
            if (modal.typeModal === "create") await handleCreateCredentials();
            if (modal.typeModal === "delete") await handleDeleteCredentials(modal.currentRow.token_id as string);
          } catch (e) {
            setError(toUserError(e));
          }
          await refetch();
        }}
      >
        {modal.typeModal === "create" && (
          <>
            <p>
              Une nouvelle paire d&apos;identifiants va être créée. Les identifiants ne seront affichés qu&apos;une
              seule fois.
            </p>
            <Input
              label="Titre (facultatif)"
              hintText="Pour reconnaître la clé, par exemple son usage"
              nativeInputProps={{ value: label, maxLength: 100, onChange: (e) => setLabel(e.target.value) }}
            />
          </>
        )}
        {modal.typeModal === "delete" && (
          <>
            <p>Êtes-vous sûr de vouloir supprimer la clé&nbsp;?</p>
            <code className="codeblock">{modal.currentRow.token_id as string}</code>
          </>
        )}
      </Modal>
    </>
  );
}
