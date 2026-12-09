import { useEffect, useState } from 'react';

/**
 * Échap masque l'infobulle sans bouger la souris (RGAA 10.13), jusqu'au survol d'un autre élément.
 * `key` identifie l'élément survolé.
 */
export function useEscapeDismiss(key: string) {
  const [dismissedKey, setDismissedKey] = useState<string | null>(null);
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setDismissedKey(key);
    };
    document.addEventListener('keydown', onKeyDown);
    return () => document.removeEventListener('keydown', onKeyDown);
  }, [key]);
  return dismissedKey === key;
}
