"use client";
import Alert from "@codegouvfr/react-dsfr/Alert";
import { useAuth } from "@/providers/AuthProvider";
import OperatorCredentialsTable from "../tables/OperatorCredentialsTable";

export default function TabOperatorCredentials() {
  const { user } = useAuth();
  if (!user?.operator_id) {
    return <Alert severity="info" small description="Les clés d'API sont réservées aux comptes opérateurs." />;
  }
  return <OperatorCredentialsTable title={`Administration des clés de l'API`} operatorId={user.operator_id} />;
}
