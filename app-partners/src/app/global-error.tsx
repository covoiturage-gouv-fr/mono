"use client";
import "@/styles/global.scss";
import ErrorPage from "./error";

// Remplace le layout racine : il faut redéclarer <html> et <body>.
export default function GlobalError(props: { error: Error & { digest?: string }; reset: () => void }) {
  return (
    <html lang="fr">
      <body>
        <ErrorPage {...props} />
      </body>
    </html>
  );
}
