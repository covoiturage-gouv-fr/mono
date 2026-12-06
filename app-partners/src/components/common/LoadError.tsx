import ActionErrorAlert from "@/components/common/ActionErrorAlert";
import Button from "@codegouvfr/react-dsfr/Button";

// Échec de chargement d'une liste : le message traduit par useApi et un bouton pour relancer la requête.
// `label` précise ce qui n'a pas pu être chargé ; la cause (error.message) la suit.
export default function LoadError({ error, label, onRetry }: { error: Error; label?: string; onRetry?: () => void }) {
  return (
    <div>
      <ActionErrorAlert message={label ? `${label} ${error.message}` : error.message} />
      {onRetry && (
        <Button priority="secondary" size="small" iconId="fr-icon-refresh-line" onClick={onRetry}>
          Réessayer
        </Button>
      )}
    </div>
  );
}
