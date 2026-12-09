export const PROVISIONAL_NOTE = "Mois en cours : données provisoires";

// Libellés au format MM/YYYY, comparés à la date locale du navigateur.
export function isLastMonthCurrent(labels: string[], now = new Date()): boolean {
  return labels.at(-1) === `${String(now.getMonth() + 1).padStart(2, "0")}/${now.getFullYear()}`;
}

export function provisionalSegment(pointCount: number, active: boolean) {
  return (ctx: { p1DataIndex: number }) => (active && ctx.p1DataIndex === pointCount - 1 ? [6, 6] : undefined);
}
