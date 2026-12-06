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
  const ordered = [...applicants].sort(
    (a, b) => a.applicationTime - b.applicationTime || a.id.localeCompare(b.id)
  );

  return ordered.map(app => {
    for (const district of app.districtPrefs.slice(0, 3)) {
      const pick = sortedCentres.find(c =>
        c.district === district &&
        (remaining.get(c.id) ?? 0) > 0 &&
        (!app.needsGroundFloor || c.groundFloor)
      );
      if (pick) {
        remaining.set(pick.id, (remaining.get(pick.id) ?? 0) - 1);
        return { applicantId: app.id, centreId: pick.id };
      }
    }
    return { applicantId: app.id, centreId: null };
  });
}
