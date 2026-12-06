import { getApiUrl } from "@/helpers/api";
import {
  ApiError,
  apiErrorMessage,
  parseBody,
  requestSignal,
  signalUnauthorized,
  toUserError,
} from "@/hooks/useApi";
import { useCallback, useState } from "react";

interface DownloadLinkResponse {
  url: string;
}

/**
 * Hook to fetch a one-time download link for an export.
 *
 * @example
 * const { downloadLink, loading, error } = useExportDownloadLink();
 * const url = await downloadLink(uuid);
 */
export function useExportDownloadLink() {
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<Error | null>(null);

  const downloadLink = useCallback(async (uuid: string): Promise<string> => {
    try {
      setLoading(true);
      setError(null);

      const response = await fetch(getApiUrl("v3", `exports/download-link/${uuid}`), {
        credentials: "include",
        signal: requestSignal(),
      });
      const parsed = parseBody(await response.text());

      if (!response.ok) {
        if (response.status === 401) signalUnauthorized();
        const message =
          response.status === 404
            ? "Ce fichier n'est plus disponible, relancez un export."
            : apiErrorMessage(response.status, parsed);
        throw new ApiError(message, response.status);
      }

      return (parsed as DownloadLinkResponse).url;
    } catch (e) {
      const err = toUserError(e);
      setError(err);
      throw err;
    } finally {
      setLoading(false);
    }
  }, []);

  return { downloadLink, loading, error };
}
