// Meilleur effort : un échec du compteur ne doit jamais gêner le téléchargement.
// Sans URL d'API configurée, aucune requête n'est émise.
export function sendHonor(apiUrl, type, employer, fetchFn = fetch) {
  const base = apiUrl?.trim();
  if (!base) return;
  fetchFn(`${base.replace(/\/$/, "")}/honor`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ type, employer }),
    keepalive: true,
  }).catch(() => {});
}
