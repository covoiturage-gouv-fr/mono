// components/common/AlertMessage.tsx
import Alert from "@codegouvfr/react-dsfr/Alert";
import { useEffect, useState } from "react";

export interface AlertProps {
  message?: string;
  title?: string;
  typeAlert: "create" | "update" | "delete" | "error";
  duration?: number;
  onClose?: () => void;
}

export default function AlertMessage(props: AlertProps) {
  const [visible, setVisible] = useState(true);
  const { message = "", title, typeAlert, duration = 5000, onClose } = props;

  const severityMap: Record<AlertProps["typeAlert"], "success" | "warning" | "error" | "info"> = {
    create: "success",
    update: "success",
    delete: "warning",
    error: "error",
  };

  // Une erreur reste affichée jusqu'à fermeture : 5 secondes ne suffisent pas à la lire.
  useEffect(() => {
    if (typeAlert === "error") return;
    const timer = setTimeout(() => {
      setVisible(false);
      onClose?.();
    }, duration);
    return () => clearTimeout(timer);
  }, [duration, onClose, typeAlert]);

  if (!visible) return null;

  return (
    <div
      style={{
        position: "fixed",
        backgroundColor: "var(--background-default-grey)",
        top: "1rem",
        right: "1rem",
        width: "min(28rem, calc(100vw - 2rem))",
        zIndex: 1000,
      }}
    >
      <Alert
        severity={severityMap[typeAlert]}
        title={title ?? defaultTitle(typeAlert)}
        description={message}
        closable
        onClose={() => {
          setVisible(false);
          onClose?.();
        }}
      />
    </div>
  );
}

function defaultTitle(type: AlertProps["typeAlert"]): string {
  switch (type) {
    case "create":
      return "Création réussie";
    case "update":
      return "Mise à jour réussie";
    case "delete":
      return "Suppression réussie";
    case "error":
      return "Erreur";
    default:
      return "Notification";
  }
}
