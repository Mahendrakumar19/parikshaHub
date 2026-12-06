// Scenario 10: a revised key re-scores affected sheets and writes a new
// numbered revision. Old marks are never overwritten.
export interface Mark {
  sheetId: string;
  raw: number;
  keyVersion: number;
  revision: number;
}

export function score(answers: Record<string, string>, key: Record<string, string[]>): number {
  // Dropped questions are recorded with an empty accepted list and award +1 to all.
  let total = 0;
  for (const [q, accepted] of Object.entries(key)) {
    if (accepted.length === 0) { total += 1; continue; }
    const a = answers[q];
    if (a === undefined || a === "") continue;
    total += accepted.includes(a) ? 1 : -0.25;
  }
  return total;
}

export function rescoreAll(
  sheets: { sheetId: string; answers: Record<string, string>; current: Mark }[],
  newKey: Record<string, string[]>,
  newKeyVersion: number
): Mark[] {
  return sheets
    .filter(s => score(s.answers, newKey) !== s.current.raw)
    .map(s => ({
      sheetId: s.sheetId,
      raw: score(s.answers, newKey),
      keyVersion: newKeyVersion,
      revision: s.current.revision + 1,
    }));
}
