// Scenario 10: a revised key re-scores affected sheets and writes a new
// numbered revision. Old marks are never overwritten.
export interface Mark {
  sheetId: string;
  raw: number;
  keyVersion: number;
  revision: number;
}

export function scoreDetails(
  answers: Record<string, string>,
  key: Record<string, string[]>
): { raw: number; wrongCount: number } {
  // Dropped questions are recorded with an empty accepted list and award +1 to all.
  let total = 0;
  let wrongCount = 0;
  for (const [q, accepted] of Object.entries(key)) {
    if (accepted.length === 0) { total += 1; continue; }
    const a = answers[q];
    if (a === undefined || a === "") continue;
    if (accepted.includes(a)) {
      total += 1;
    } else {
      total -= 0.25;
      wrongCount += 1;
    }
  }
  return { raw: total, wrongCount };
}

export function score(answers: Record<string, string>, key: Record<string, string[]>): number {
  return scoreDetails(answers, key).raw;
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

function meanAndSd(nums: number[]): { mean: number; sd: number } {
  if (nums.length === 0) return { mean: 0, sd: 0 };
  const mean = nums.reduce((a, b) => a + b, 0) / nums.length;
  const variance = nums.reduce((acc, x) => acc + (x - mean) ** 2, 0) / nums.length;
  return { mean, sd: Math.sqrt(variance) };
}

/**
 * Brief normalisation formula:
 * normalised = (raw - shiftMean) / shiftSd * overallSd + overallMean, rounded to 2 decimal places.
 */
export function computeNormalisedMap(
  entries: { sheetId: string; shiftId: string; raw: number }[]
): Map<string, number> {
  const out = new Map<string, number>();
  if (entries.length === 0) return out;
  const overall = meanAndSd(entries.map(e => e.raw));
  const byShift = new Map<string, number[]>();
  for (const e of entries) {
    const arr = byShift.get(e.shiftId) ?? [];
    arr.push(e.raw);
    byShift.set(e.shiftId, arr);
  }
  const shiftStats = new Map<string, { mean: number; sd: number }>();
  for (const [s, arr] of byShift) {
    shiftStats.set(s, meanAndSd(arr));
  }
  for (const e of entries) {
    const st = shiftStats.get(e.shiftId)!;
    const val =
      st.sd === 0
        ? overall.mean
        : ((e.raw - st.mean) / st.sd) * overall.sd + overall.mean;
    out.set(e.sheetId, Number(val.toFixed(2)));
  }
  return out;
}
