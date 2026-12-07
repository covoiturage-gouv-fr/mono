"use client";
import Alert from "@codegouvfr/react-dsfr/Alert";
import { useSearchParams } from "next/navigation";
import CampagneFormPage from "../CampagneFormPage";

const isUuid = (v: string) => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(v);

export default function ModifierCampagne() {
  const uuid = useSearchParams().get("uuid");
  if (!uuid || !isUuid(uuid)) return <Alert severity="error" small description="Campagne introuvable." />;
  return <CampagneFormPage uuid={uuid} />;
}
