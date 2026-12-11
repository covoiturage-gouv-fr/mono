// Motif « contient » pour `LIKE ... ESCAPE '\'` : `%`, `_` et `\` saisis sont des caractères littéraux.
export function likeContains(s: string): string {
  return `%${s.replace(/[\\%_]/g, "\\$&")}%`;
}
