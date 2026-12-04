import { DatalakeJourneysRepository } from "./DatalakeJourneysRepository.ts";
import { JourneysRepository } from "./JourneysRepository.ts";

// Datalake seulement si URL et clé sont toutes deux renseignées (demo, local et CI gardent la base API).
export function journeysRepositoryFor(env: { url?: string; key?: string }) {
  return env.url && env.key ? DatalakeJourneysRepository : JourneysRepository;
}
