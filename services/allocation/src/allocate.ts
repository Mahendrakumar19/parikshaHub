// Deterministic seat allocation (scenario 2, invariants 2 and 3).
// Applicants are processed in (applicationTime, applicantId) order so the
// result never depends on input order or on how many times it runs.

export interface Centre {
  id: string;
  district: string;
  seats: number;
  groundFloor: boolean;
}

export interface Applicant {
  id: string;
  applicationTime: number; // epoch ms
  districtPrefs: string[]; // up to 3, in order
  needsGroundFloor: boolean;
  dob?: string;
}

export interface Allocation {
  applicantId: string;
  centreId: string | null; // null = unallocated, needs manual review
}

export function allocate(centres: Centre[], applicants: Applicant[]): Allocation[] {
  const remaining = new Map(centres.map(c => [c.id, c.seats]));
  const sortedCentres = [...centres].sort((a, b) => a.id.localeCompare(b.id));

  // Pre-index centres by district in deterministic id order so 9 lakh scale stays O(N)
  const byDistrict = new Map<string, Centre[]>();
  for (const c of sortedCentres) {
    const list = byDistrict.get(c.district);
    if (list) list.push(c);
    else byDistrict.set(c.district, [c]);
  }

  const ordered = [...applicants].sort(
    (a, b) => a.applicationTime - b.applicationTime || a.id.localeCompare(b.id)
  );

  return ordered.map(app => {
    const prefs = app.districtPrefs;
    const limit = Math.min(3, prefs.length);
    for (let i = 0; i < limit; i++) {
      const list = byDistrict.get(prefs[i]);
      if (!list) continue;
      for (let j = 0; j < list.length; j++) {
        const c = list[j];
        if ((remaining.get(c.id) ?? 0) > 0 && (!app.needsGroundFloor || c.groundFloor)) {
          remaining.set(c.id, (remaining.get(c.id) ?? 0) - 1);
          return { applicantId: app.id, centreId: c.id };
        }
      }
    }
    return { applicantId: app.id, centreId: null };
  });
}
