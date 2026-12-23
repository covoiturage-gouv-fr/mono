const ENDPOINT = "https://api-adresse.data.gouv.fr/search/";

// Base Adresse Nationale : toute erreur donne une liste vide, la saisie libre reste possible.
export async function searchAddress(term, fetchFn = fetch) {
  const query = term?.trim();
  if (!query) return [];
  try {
    const res = await fetchFn(`${ENDPOINT}?q=${encodeURIComponent(query)}&limit=20`);
    const { features } = await res.json();
    const labels = features.map((feature) => feature.properties.label);
    return labels.every((label) => typeof label === "string") ? labels : [];
  } catch {
    return [];
  }
}
